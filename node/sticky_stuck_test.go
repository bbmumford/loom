/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"fmt"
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

// entries is the sticky memory's entry count across its kills and until maps.
func entries(s *stickyStuckMemory) int { return len(s.kills) + len(s.until) }

// Pairs that are never queried again leave on the next write once expired: a
// kills entry when its newest kill has left stickyStuckWindow, a suppression
// when it has ended. Kills expire before suppressions do, and a clear sweeps
// as a kill does.
func TestExpiredPairsLeaveTheStickyMemoryOnTheNextWrite(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := t0
	s := clockAt(&at)
	for i := 0; i < 100; i++ {
		s.noteKill(fmt.Sprintf("killed-%d", i))
		for j := 0; j < stickyStuckThreshold; j++ {
			s.noteKill(fmt.Sprintf("held-%d", i))
		}
	}
	at = t0.Add(stickyStuckWindow)
	s.noteKill("fresh")
	if len(s.kills) != 1 {
		t.Fatalf("a kill after the window left %d kills entries, want only the new pair's", len(s.kills))
	}
	if len(s.until) != 100 {
		t.Fatalf("%d suppressions held after the kill window, want the 100 still active", len(s.until))
	}
	at = t0.Add(stickyStuckWindow + stickyStuckSuppression)
	s.clear("never-killed")
	if len(s.kills) != 0 || len(s.until) != 0 {
		t.Fatalf("a clear after every kill and suppression expired left %d kills and %d suppressions", len(s.kills), len(s.until))
	}
}

// Peers come and go: a churn of pairs that each take one kill and are never
// queried again keeps the sticky memory within its cap (stickyStuckMaxEntries
// unless maxEntries is set; a small one here keeps the churn short) by
// evicting, and counting, the kills entry whose newest kill is oldest, while a
// pair suppressed before the churn stays suppressed through it.
func TestTheStickyMemoryStaysWithinItsCapUnderChurn(t *testing.T) {
	if got := (&stickyStuckMemory{}).capacity(); got != stickyStuckMaxEntries {
		t.Fatalf("an unset maxEntries caps the memory at %d, want stickyStuckMaxEntries (%d)", got, stickyStuckMaxEntries)
	}
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s := clockAt(&at)
	s.maxEntries = 64
	for i := 0; i < stickyStuckThreshold; i++ {
		s.noteKill("held")
	}
	churn := 2 * s.maxEntries
	for i := 0; i < churn; i++ {
		at = at.Add(time.Millisecond)
		s.noteKill(fmt.Sprintf("churn-%d", i))
		if n := entries(s); n > s.maxEntries {
			t.Fatalf("after %d churned pairs the memory holds %d entries; its cap is %d", i+1, n, s.maxEntries)
		}
	}
	if !s.suppressed("held") {
		t.Fatal("the churn of pairs that took one kill evicted an active suppression")
	}
	if _, ok := s.kills["churn-0"]; ok {
		t.Fatal("the oldest churned pair outlived the cap")
	}
	if _, ok := s.kills[fmt.Sprintf("churn-%d", churn-1)]; !ok {
		t.Fatal("the newest churned pair was evicted")
	}
	// One suppression and maxEntries-1 kills entries fill the cap; each
	// churned pair after that evicts one.
	if want := uint64(churn - (s.maxEntries - 1)); s.evicted != want {
		t.Fatalf("%d evictions counted, want %d", s.evicted, want)
	}
}

// When every entry at the cap is an active suppression, a new pair evicts the
// suppression that ends first.
func TestAFullMemoryOfSuppressionsEvictsTheOneEndingFirst(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s := clockAt(&at)
	s.maxEntries = 64
	for i := 0; i < s.maxEntries; i++ {
		at = at.Add(time.Millisecond)
		for j := 0; j < stickyStuckThreshold; j++ {
			s.noteKill(fmt.Sprintf("held-%d", i))
		}
	}
	s.noteKill("new")
	if entries(s) != s.maxEntries {
		t.Fatalf("the memory holds %d entries, want its cap %d", entries(s), s.maxEntries)
	}
	if _, ok := s.until["held-0"]; ok {
		t.Fatal("the suppression ending first was kept at the cap")
	}
	if !s.suppressed("held-1") || !s.suppressed(fmt.Sprintf("held-%d", s.maxEntries-1)) {
		t.Fatal("a later-ending suppression was evicted")
	}
}
