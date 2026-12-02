/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"sync"
	"time"
)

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
type stickyStuckMemory struct {
	mu    sync.Mutex
	kills map[string][]time.Time
	until map[string]time.Time
	// now is time.Now unless a test sets it.
	now func() time.Time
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
		s.kills[key] = kept
		return time.Time{}, false
	}
	delete(s.kills, key)
	if s.until == nil {
		s.until = map[string]time.Time{}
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
	delete(s.kills, key)
	delete(s.until, key)
}
