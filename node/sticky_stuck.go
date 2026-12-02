/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"sync"
	"time"
)

// stickyStuckMaxEntries bounds the sticky memory: the entries of its kills and
// until maps together. The peer store keeps at most peerStoreMaxEntries peers
// and a peer has one pair per transport Protocol, so this holds every pair of
// a full peer store with room to spare; past it the memory evicts rather than
// grows.
const stickyStuckMaxEntries = 4096

// stickyStuckMemory is the sticky bad-path memory: the stuck-kills each (peer,
// transport) pair took within the last stickyStuckWindow, and the time until
// which a pair that took stickyStuckThreshold of them is suppressed.
// noteStuckProto records a kill, noteStuckRecovery clears the pair, and tryDial
// and dialIsSuppressed refuse a suppressed pair, so the dialer and the upgrader
// stay on the transport that works. It sits on top of the quality tracker's
// growing cooldown, which caps at minutes; the suppression holds a protocol
// that keeps dying for stickyStuckSuppression. Its keys are dialKeyFor's, and
// it outlives any one peerConn, so a reconnect does not reset it. Its mutex is
// a leaf: nothing else is locked while it is held.
//
// Its retained state is bounded by entries, bytes and lifetime, because peers
// come and go and a pair may never be queried again: at most capacity()
// entries; at most stickyStuckThreshold-1 kill times per
// kills entry (the kill that reaches the threshold moves the pair to until);
// and an entry lives until its newest kill leaves stickyStuckWindow or its
// suppression ends, because every write (noteKill, clear) first sweeps both
// maps of expired entries. A write that needs a new entry at the cap evicts
// the kills entry whose newest kill is oldest, and a suppression (the one that
// ends first) only when no kills entry is left, so an active suppression
// outlives the churn of pairs that merely took a kill. evicted counts the
// evictions, and dbgPeers reports each.
type stickyStuckMemory struct {
	mu      sync.Mutex
	kills   map[string][]time.Time
	until   map[string]time.Time
	evicted uint64
	// now is time.Now, and maxEntries is stickyStuckMaxEntries, unless a test
	// sets them.
	now        func() time.Time
	maxEntries int
}

// capacity is the most entries the memory holds.
func (s *stickyStuckMemory) capacity() int {
	if s.maxEntries > 0 {
		return s.maxEntries
	}
	return stickyStuckMaxEntries
}

func (s *stickyStuckMemory) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// noteKill records a stuck-kill of key. When the kills within the window reach
// the threshold, key is suppressed for stickyStuckSuppression from now, its
// kills are cleared, and the end of the suppression is returned with true.
func (s *stickyStuckMemory) noteKill(key string) (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock()
	s.sweep(now)
	kept := s.kills[key][:0]
	for _, at := range s.kills[key] {
		if now.Sub(at) < stickyStuckWindow {
			kept = append(kept, at)
		}
	}
	kept = append(kept, now)
	if len(kept) < stickyStuckThreshold {
		if s.kills == nil {
			s.kills = map[string][]time.Time{}
		}
		if _, held := s.kills[key]; !held {
			s.makeRoom()
		}
		s.kills[key] = kept
		return time.Time{}, false
	}
	delete(s.kills, key)
	if s.until == nil {
		s.until = map[string]time.Time{}
	}
	if _, held := s.until[key]; !held {
		s.makeRoom()
	}
	end := now.Add(stickyStuckSuppression)
	s.until[key] = end
	return end, true
}

// suppressed reports whether key is suppressed now; an elapsed suppression is
// forgotten.
func (s *stickyStuckMemory) suppressed(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	end, ok := s.until[key]
	if !ok {
		return false
	}
	if !s.clock().Before(end) {
		delete(s.until, key)
		return false
	}
	return true
}

// clear forgets key's kills and any suppression of it.
func (s *stickyStuckMemory) clear(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sweep(s.clock())
	delete(s.kills, key)
	delete(s.until, key)
}

// sweep drops every kills entry whose newest kill has left stickyStuckWindow
// and every suppression that has ended. The cap bounds its work to capacity()
// entries; writes are stuck-kills and recoveries, so it never runs on the dial
// path. s.mu is held.
func (s *stickyStuckMemory) sweep(now time.Time) {
	for key, at := range s.kills {
		if len(at) == 0 || now.Sub(at[len(at)-1]) >= stickyStuckWindow {
			delete(s.kills, key)
		}
	}
	for key, end := range s.until {
		if !now.Before(end) {
			delete(s.until, key)
		}
	}
}

// makeRoom evicts one entry when the memory is at capacity(), so the caller can
// add one: the kills entry whose newest kill is oldest, or, when no
// kills entry is left, the suppression that ends first. The caller has swept
// first, so nothing it evicts has expired. s.mu is held.
func (s *stickyStuckMemory) makeRoom() {
	if len(s.kills)+len(s.until) < s.capacity() {
		return
	}
	var victim string
	var oldest time.Time
	found, suppressedVictim := false, false
	for key, at := range s.kills {
		if newest := at[len(at)-1]; !found || newest.Before(oldest) {
			victim, oldest, found = key, newest, true
		}
	}
	if !found {
		suppressedVictim = true
		for key, end := range s.until {
			if !found || end.Before(oldest) {
				victim, oldest, found = key, end, true
			}
		}
	}
	if suppressedVictim {
		delete(s.until, victim)
	} else {
		delete(s.kills, victim)
	}
	s.evicted++
	dbgPeers.Printf("sticky memory at its cap of %d entries: evicted %s (suppressed=%t; %d evictions)",
		s.capacity(), victim, suppressedVictim, s.evicted)
}
