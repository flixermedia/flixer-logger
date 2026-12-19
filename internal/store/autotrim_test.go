package store

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestAutoTrimClearsOldestLogsWithoutSchedule(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer s.Close()

	sample := func(id string, at time.Time) Event {
		return Event{
			SchemaVersion: 1,
			EventID:       id,
			Time:       at,
			Level:      "info",
			InstanceID: "inst-1",
			App:        "flixer",
			Message:    strings.Repeat("x", 256),
		}
	}

	base := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	if _, err := s.PutBatch("a", []Event{sample("ev-1", base)}); err != nil {
		t.Fatalf("put ev-1: %v", err)
	}
	usageOne, err := s.LogicalUsage("a")
	if err != nil {
		t.Fatalf("usage: %v", err)
	}

	// Cap at 2 events worth of bytes; inserting a 3rd/4th event should auto-trim oldest.
	s.SetAutoTrimLimit(usageOne * 2)
	for i := 2; i <= 5; i++ {
		if _, err := s.PutBatch("a", []Event{sample(fmt.Sprintf("ev-%d", i), base.Add(time.Duration(i)*time.Second))}); err != nil {
			t.Fatalf("put ev-%d: %v", i, err)
		}
	}

	finalUsage, err := s.LogicalUsage("a")
	if err != nil {
		t.Fatalf("final usage: %v", err)
	}
	if finalUsage > usageOne*2 {
		t.Fatalf("expected auto-trim to keep usage <= %d, got %d", usageOne*2, finalUsage)
	}
	events, _, err := s.Search(context.Background(), "a", SearchRequest{Start: base.Add(-time.Minute), End: time.Now().Add(time.Minute), Limit: 10})
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if len(events) == 0 || events[0].EventID != "ev-5" {
		t.Fatalf("expected newest event ev-5 to remain, got %+v", events)
	}
	for _, ev := range events {
		if ev.EventID == "ev-1" {
			t.Fatalf("expected oldest event ev-1 to be auto-trimmed")
		}
	}
}

func TestTrimToLimitTrimsAcrossAllDeployments(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer s.Close()

	base := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	mk := func(id string) Event {
		return Event{
			SchemaVersion: 1,
			EventID:       id,
			Time:          base,
			Level:         "info",
			InstanceID:    "inst-1",
			App:           "flixer",
			Message:       strings.Repeat("y", 256),
		}
	}

	if _, err := s.PutBatch("dep-old", []Event{mk("old-1"), mk("old-2")}); err != nil {
		t.Fatalf("put dep-old: %v", err)
	}
	if _, err := s.PutBatch("dep-new", []Event{mk("new-1")}); err != nil {
		t.Fatalf("put dep-new: %v", err)
	}
	oneUsage, err := s.LogicalUsage("dep-new")
	if err != nil {
		t.Fatalf("usage: %v", err)
	}

	s.SetAutoTrimLimit(oneUsage)
	if err := s.TrimToLimit(); err != nil {
		t.Fatalf("TrimToLimit: %v", err)
	}

	oldUsage, err := s.LogicalUsage("dep-old")
	if err != nil {
		t.Fatalf("old usage: %v", err)
	}
	newUsage, err := s.LogicalUsage("dep-new")
	if err != nil {
		t.Fatalf("new usage: %v", err)
	}
	if oldUsage+newUsage > oneUsage {
		t.Fatalf("expected combined usage <= %d, got %d", oneUsage, oldUsage+newUsage)
	}
}
