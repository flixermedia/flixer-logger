package store

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble"
)

const autoTrimBatchSize = 500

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

func (s *Store) autoTrimLocked(deployment string) error {
	maxBytes := s.autoTrimMaxBytes
	if maxBytes == 0 {
		return nil
	}
	usage, err := s.LogicalUsage(deployment)
	if err != nil {
		return err
	}
	dbBytes := s.db.Metrics().DiskSpaceUsage()
	if dbBytes <= maxBytes && usage <= maxBytes {
		return nil
	}
	target := maxBytes * 85 / 100
	var excess uint64
	if dbBytes > target {
		excess = dbBytes - target
	}
	if usage > target && usage-target > excess {
		excess = usage - target
	}
	var trimmedBytes uint64
	trimmedEvents := 0
	for i := 0; i < 20 && trimmedBytes < excess; i++ {
		deleted, bytesFreed, err := s.deleteOldestLocked(deployment, autoTrimBatchSize)
		if err != nil {
			return err
		}
		trimmedEvents += deleted
		trimmedBytes += bytesFreed
		if deleted < autoTrimBatchSize {
			break
		}
	}
	if trimmedEvents > 0 {
		s.compactLogRangesLocked()
	}
	return nil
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
