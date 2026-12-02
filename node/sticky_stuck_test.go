/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"testing"
	"time"
)

// clockAt returns a sticky memory whose clock reads *at.
func clockAt(at *time.Time) *stickyStuckMemory {
	return &stickyStuckMemory{now: func() time.Time { return *at }}
}

// Only kills within stickyStuckWindow of the newest add up: kills 20 and 40
// minutes after a first do not suppress (the first has left the window by the
// third), and a fourth 5 minutes later, the third within 30 minutes, does.
func TestStuckKillsAddUpOnlyWithinTheWindow(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := t0
	s := clockAt(&at)
	for _, d := range []time.Duration{0, 20 * time.Minute, 40 * time.Minute} {
		at = t0.Add(d)
		if _, ok := s.noteKill("k"); ok {
			t.Fatalf("kill at +%s suppressed; the kill at +0 is outside the window by +40m", d)
		}
	}
	if s.suppressed("k") {
		t.Fatal("suppressed with only two kills inside the window")
	}
	at = t0.Add(45 * time.Minute)
	end, ok := s.noteKill("k")
	if !ok {
		t.Fatal("three kills within the window (+20m, +40m, +45m) did not suppress")
	}
	if want := at.Add(stickyStuckSuppression); !end.Equal(want) {
		t.Fatalf("suppressed until %s, want %s", end, want)
	}
}

// A suppression lasts stickyStuckSuppression and then ends by itself; clear
// ends it at once.
func TestASuppressionEndsAfterItsWindowOrWhenCleared(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s := clockAt(&at)
	for i := 0; i < stickyStuckThreshold; i++ {
		s.noteKill("k")
	}
	start := at
	at = start.Add(stickyStuckSuppression - time.Second)
	if !s.suppressed("k") {
		t.Fatal("the suppression ended before its window")
	}
	at = start.Add(stickyStuckSuppression)
	if s.suppressed("k") {
		t.Fatal("the suppression outlasted its window")
	}
	at = start
	for i := 0; i < stickyStuckThreshold; i++ {
		s.noteKill("k")
	}
	s.clear("k")
	if s.suppressed("k") {
		t.Fatal("clear left the suppression in place")
	}
	for i := 0; i < stickyStuckThreshold-1; i++ {
		s.noteKill("k")
	}
	s.clear("k")
	for i := 0; i < stickyStuckThreshold-1; i++ {
		if _, ok := s.noteKill("k"); ok {
			t.Fatal("clear left kills behind: the kills after it reached the threshold early")
		}
	}
}
