/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"context"
	"log"

	"github.com/ORBTR/aether"
	"github.com/bbmumford/loom/core/streams"
)

// gossipStreams is one session's pair of gossip streams: stream 0 and the reconcile
// stream, each with its streams.Reopener. AcceptMeshConnection's gossip loops pass current
// to each run and call reopenEnded before it.
type gossipStreams struct {
	gossip, reconcile                 aether.Stream
	gossipReopener, reconcileReopener streams.Reopener
}

// reopenEnded establishes again whichever of the two streams has ended: a typed
// reset leaves the session up and the stream gone from both ends, and a gossip loop
// handed that stream again would fail every exchange for the session's life. A
// stream still open is left in place. It returns false when a reopen ended, which
// happens only with ctx or the session. The side that claims waits here for the
// opener's OPEN; the session's other streams run on their own goroutines.
func (g *gossipStreams) reopenEnded(ctx context.Context, nodeID string) bool {
	reopenOne := func(st *aether.Stream, r *streams.Reopener) bool {
		if (*st).IsOpen() {
			return true
		}
		_ = (*st).Reset(aether.ResetCancel)
		fresh, err := r.Reopen(ctx)
		if err != nil {
			dbgAether.Printf("%s: gossip stream %d reopen ended: %v", truncID(nodeID), r.StreamID(), err)
			return false
		}
		log.Printf("[AETHER] %s: gossip stream %d reopened", truncID(nodeID), r.StreamID())
		*st = fresh
		return true
	}
	return reopenOne(&g.gossip, &g.gossipReopener) && reopenOne(&g.reconcile, &g.reconcileReopener)
}

// gossipStreamConfig is stream 0's configuration. On a Noise session the initial
// credit is the window this stream holds for the peer, and MaxCredit the ceiling
// OpenStream checks it against. A byte-stream session runs no aether credit; its
// delivery queue holds 1 MiB per stream.
func gossipStreamConfig() aether.StreamConfig {
	return aether.StreamConfig{
		StreamID: streams.StreamGossip, Reliability: aether.BestEffort, Priority: 64,
		InitialCredit: 1 * 1024 * 1024,
		MaxCredit:     2 * 1024 * 1024,
	}
}

// rpcStreamConfig is Stream 1's configuration; RPC payloads are typically under
// 10 KB but can batch, and on a Noise session 256 KB is the window for them.
func rpcStreamConfig() aether.StreamConfig {
	return aether.StreamConfig{
		StreamID: streams.StreamRPC, Reliability: aether.ReliableOrdered, Priority: 128,
		InitialCredit: 256 * 1024,
	}
}

// keepaliveStreamConfig is stream 2's configuration. It runs no FEC: nothing is sent
// through this stream, because AcceptMeshConnection's keepalive goes through
// Session.Ping, whose PING frames FEC does not cover, and a lost ping is what that
// loop's retries are for. Its credit is small because pings are under 50 bytes.
func keepaliveStreamConfig() aether.StreamConfig {
	return aether.StreamConfig{
		StreamID: streams.StreamKeepalive, Reliability: aether.UnreliableSequenced, Priority: 255,
		LatencyClass:  aether.ClassREALTIME,
		InitialCredit: 16 * 1024,
	}
}

// reconcileStreamConfig is the stream carrying G4 set-difference cells and G6
// snapshot frames. Its priority class matches gossip's, below RPC, keepalive and
// control, because reconcile is bulk convergence traffic. Its credit is smaller than
// gossip's because a G4 round moves O(|delta|).
func reconcileStreamConfig() aether.StreamConfig {
	return aether.StreamConfig{
		StreamID: streams.StreamReconcile, Reliability: aether.BestEffort, Priority: 64,
		InitialCredit: 256 * 1024,
		MaxCredit:     1 * 1024 * 1024,
	}
}
