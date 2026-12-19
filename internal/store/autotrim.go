package store

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/cockroachdb/pebble"
)

const autoTrimBatchSize = 2000

// SetAutoTrimLimit configures an automatic size cap (in bytes) above which
// oldest log events are deleted on ingestion and Pebble ranges are compacted.
// Zero disables automatic trimming.
func (s *Store) SetAutoTrimLimit(maxBytes uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.autoTrimMaxBytes = maxBytes
}

// AutoTrimLimit returns the configured automatic size cap in bytes (0 if disabled).
func (s *Store) AutoTrimLimit() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.autoTrimMaxBytes
}

// TrimToLimit trims oldest events across all deployments until usage and disk space
// are within the configured autoTrimMaxBytes limit.
func (s *Store) TrimToLimit() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.autoTrimAllLocked("")
}

func (s *Store) autoTrimLocked(preferredDeployment string) error {
	return s.autoTrimAllLocked(preferredDeployment)
}

func (s *Store) autoTrimAllLocked(preferredDeployment string) error {
	maxBytes := s.autoTrimMaxBytes
	if maxBytes == 0 {
		return nil
	}
	deployments, totalUsage, err := s.totalLogicalUsageLocked(preferredDeployment)
	if err != nil {
		return err
	}
	dbBytes := s.db.Metrics().DiskSpaceUsage()
	if dbBytes <= maxBytes && totalUsage <= maxBytes {
		return nil
	}

	target := maxBytes * 85 / 100
	var excess uint64
	if dbBytes > target {
		excess = dbBytes - target
	}
	if totalUsage > target && totalUsage-target > excess {
		excess = totalUsage - target
	}

	var trimmedBytes uint64
	var sinceCompact uint64
	const compactEveryBytes = 256 << 20
	trimmedEvents := 0
	for _, deployment := range deployments {
		for trimmedBytes < excess {
			deleted, bytesFreed, err := s.deleteOldestLocked(deployment, autoTrimBatchSize)
			if err != nil {
				return err
			}
			trimmedEvents += deleted
			trimmedBytes += bytesFreed
			sinceCompact += bytesFreed
			if sinceCompact >= compactEveryBytes {
				s.compactLogRangesLocked()
				sinceCompact = 0
			}
			if deleted < autoTrimBatchSize {
				break
			}
		}
		if trimmedBytes >= excess {
			break
		}
	}

	if sinceCompact > 0 || (trimmedEvents == 0 && dbBytes > maxBytes) {
		s.compactLogRangesLocked()
	}
	return nil
}

func (s *Store) totalLogicalUsageLocked(preferred string) ([]string, uint64, error) {
	seen := make(map[string]struct{})
	var deployments []string
	var total uint64

	add := func(dep string) error {
		if dep == "" {
			return nil
		}
		if _, ok := seen[dep]; ok {
			return nil
		}
		seen[dep] = struct{}{}
		deployments = append(deployments, dep)
		u, err := s.LogicalUsage(dep)
		if err != nil {
			return err
		}
		total += u
		return nil
	}

	if err := add(preferred); err != nil {
		return nil, 0, err
	}

	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: []byte("events/"), UpperBound: []byte("events0")})
	if err != nil {
		return nil, 0, err
	}
	defer iter.Close()
	for valid := iter.First(); valid; {
		key := string(iter.Key())
		rest := strings.TrimPrefix(key, "events/")
		slash := strings.IndexByte(rest, '/')
		if slash <= 0 {
			valid = iter.Next()
			continue
		}
		encoded := rest[:slash]
		rawDep, decErr := base64.RawURLEncoding.DecodeString(encoded)
		if decErr == nil {
			if err := add(string(rawDep)); err != nil {
				return nil, 0, err
			}
		}
		// Jump directly past this deployment's prefix so scanning is O(deployments).
		valid = iter.SeekGE([]byte("events/" + encoded + "0"))
	}
	if err := iter.Error(); err != nil {
		return nil, 0, err
	}
	return deployments, total, nil
}

func (s *Store) deleteOldestLocked(deployment string, limit int) (int, uint64, error) {
	p := prefix(deployment)
	iter, err := s.db.NewIter(&pebble.IterOptions{LowerBound: []byte(p), UpperBound: []byte(p + "~")})
	if err != nil {
		return 0, 0, err
	}
	defer iter.Close()
	batch := s.db.NewBatch()
	defer batch.Close()
	deleted := 0
	var deletedBytes uint64
	counts := make(map[string]int64)
	for valid := iter.First(); valid && deleted < limit; valid = iter.Next() {
		var event Event
		if err := json.Unmarshal(iter.Value(), &event); err != nil {
			return 0, 0, fmt.Errorf("decode retained event: %w", err)
		}
		if event.DeploymentID != deployment {
			return 0, 0, errors.New("retained event deployment does not match key")
		}
		if err := deleteRetainedEvent(batch, iter.Key(), event); err != nil {
			return 0, 0, err
		}
		deletedBytes += uint64(len(iter.Value()))
		deleted++
		changeEventCounts(counts, event, -1)
	}
	if err := iter.Error(); err != nil {
		return 0, 0, err
	}
	if err := s.commitRetention(batch, deployment, deletedBytes, counts); err != nil {
		return 0, 0, err
	}
	return deleted, deletedBytes, nil
}

func (s *Store) compactLogRangesLocked() {
	for _, bounds := range [][2]string{{"events/", "events0"}, {"index/", "index0"}, {"id/", "id0"}} {
		_ = s.db.Compact([]byte(bounds[0]), []byte(bounds[1]), false)
	}
}
