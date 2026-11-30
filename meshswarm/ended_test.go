/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package meshswarm

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/ORBTR/aether"
	"github.com/bbmumford/loom/core/streams"
	"github.com/bbmumford/swarm"
)

// A plain end of the swarm stream reports the stream ended, once, for that peer and
// after it has left; a stream UnregisterPeer ends is not reported.
func TestTheEndedHookFiresOnlyWhenTheStreamEndsOnItsOwn(t *testing.T) {
	ta, _, sa, _, st, peer := swarmPair(t)
	var left, ended, wrong atomic.Int64
	ta.OnPeerLeave(func(swarm.NodeID) { left.Add(1) })
	ta.OnStreamEnded(func(id swarm.NodeID) {
		if id != "vl1_bbb" || left.Load() == 0 {
			wrong.Add(1)
		}
		ended.Add(1)
	})
	ta.AcceptPeer("vl1_bbb", sa, st)
	if err := peer.Reset(aether.ResetCancel); err != nil {
		t.Fatal(err)
	}
	reopenWaitFor(t, "no ended report after a plain RESET", func() bool { return ended.Load() != 0 })
	time.Sleep(2 * streams.ReopenMin)
	if ended.Load() != 1 || wrong.Load() != 0 {
		t.Fatalf("after a plain end: %d ended reports, %d for another peer or before the leave; want 1 and 0", ended.Load(), wrong.Load())
	}

	tc, _, sc, _, sct, _ := swarmPair(t)
	var unregEnded atomic.Int64
	tc.OnStreamEnded(func(swarm.NodeID) { unregEnded.Add(1) })
	tc.AcceptPeer("vl1_bbb", sc, sct)
	tc.UnregisterPeer("vl1_bbb")
	time.Sleep(2 * streams.ReopenMin)
	if n := unregEnded.Load(); n != 0 {
		t.Fatalf("UnregisterPeer's end gave %d ended reports, want 0", n)
	}
}
