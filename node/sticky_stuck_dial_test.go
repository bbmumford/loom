/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"testing"

	aether "github.com/ORBTR/aether"
)

// stuckPeer is a peer whose sessions the stall detector killed. Its region is
// unknown, so it is not same-region same-origin with this node.
func stuckPeer() *peerConn { return &peerConn{nodeID: testNodeIDA} }

// A protocol that takes stickyStuckThreshold stuck-kills is held off for the
// dialer and the upgrader (both gate on tryDial) and reads as suppressed, while
// the peer's other transports and other peers' same transport stay open; one
// kill fewer holds nothing off.
func TestStuckKillsHoldAProtocolOffForTheDialerAndTheUpgrader(t *testing.T) {
	m := trackedManager()
	peer := stuckPeer()
	for i := 0; i < stickyStuckThreshold-1; i++ {
		m.noteStuckProto(peer, aether.ProtoNoise)
	}
	if !m.tryDial(testNodeIDA, aether.ProtoNoise) {
		t.Fatalf("%d stuck-kills held noise-UDP off; it takes %d", stickyStuckThreshold-1, stickyStuckThreshold)
	}
	m.noteStuckProto(peer, aether.ProtoNoise)
	if m.tryDial(testNodeIDA, aether.ProtoNoise) {
		t.Fatalf("noise-UDP is still dialled after %d stuck-kills within the window", stickyStuckThreshold)
	}
	if !m.dialIsSuppressed(testNodeIDA, aether.ProtoNoise) {
		t.Fatal("dialIsSuppressed does not report the held-off protocol")
	}
	if !m.tryDial(testNodeIDA, aether.ProtoWebSocket) {
		t.Fatal("the peer's WebSocket transport is held off by noise-UDP's stuck-kills")
	}
	if !m.tryDial(testNodeIDB, aether.ProtoNoise) {
		t.Fatal("another peer's noise-UDP is held off by this peer's stuck-kills")
	}
}

// A same-region same-origin peer must stay on noise-UDP, so its noise-UDP
// stuck-kills hold nothing off; its other transports are held off as any
// peer's are.
func TestASameRegionSameOriginPeersNoiseUDPIsNeverHeldOff(t *testing.T) {
	m := trackedManager()
	m.selfRegion = "syd"
	peer := &peerConn{nodeID: testNodeIDA, peerRegion: "syd"}
	for i := 0; i < stickyStuckThreshold+1; i++ {
		m.noteStuckProto(peer, aether.ProtoNoise)
		m.noteStuckProto(peer, aether.ProtoWebSocket)
	}
	if !m.tryDial(testNodeIDA, aether.ProtoNoise) {
		t.Fatal("a same-region same-origin peer's noise-UDP is held off")
	}
	if m.tryDial(testNodeIDA, aether.ProtoWebSocket) {
		t.Fatal("the same peer's WebSocket transport is not held off after its stuck-kills")
	}
}

// gossipSucceeds is the gossip-success path's stuck accounting for one
// exchange on proto, as AcceptMeshConnection's gossip loop does it: the
// peer's success count, then noteStuckRecovery.
func gossipSucceeds(m *ConnectionManager, peer *peerConn, proto aether.Protocol) {
	peer.successCount++
	m.noteStuckRecovery(peer, proto)
}

// Sustained successful gossip on the protocol (stuckRecoverySuccesses
// successes on it) releases it at once; one success fewer does not.
func TestRecoveryReleasesAHeldOffProtocol(t *testing.T) {
	m := trackedManager()
	peer := stuckPeer()
	for i := 0; i < stickyStuckThreshold; i++ {
		m.noteStuckProto(peer, aether.ProtoNoise)
	}
	if m.tryDial(testNodeIDA, aether.ProtoNoise) {
		t.Fatal("noise-UDP is not held off after its stuck-kills")
	}
	for i := 0; i < stuckRecoverySuccesses-1; i++ {
		gossipSucceeds(m, peer, aether.ProtoNoise)
	}
	if !m.dialIsSuppressed(testNodeIDA, aether.ProtoNoise) {
		t.Fatalf("noise-UDP is released after %d successes on it; it takes %d", stuckRecoverySuccesses-1, stuckRecoverySuccesses)
	}
	gossipSucceeds(m, peer, aether.ProtoNoise)
	if !m.tryDial(testNodeIDA, aether.ProtoNoise) {
		t.Fatal("noise-UDP is still held off after the peer recovered on it")
	}
}

// interleave runs rounds of stuckRecoverySuccesses WebSocket successes each
// followed by one noise-UDP success, as a peer whose gossip alternates between
// its transports does.
func interleave(m *ConnectionManager, peer *peerConn, rounds int) {
	for i := 0; i < rounds; i++ {
		for j := 0; j < stuckRecoverySuccesses; j++ {
			gossipSucceeds(m, peer, aether.ProtoWebSocket)
		}
		gossipSucceeds(m, peer, aether.ProtoNoise)
	}
}

// Recovery is counted per transport: WebSocket successes interleaved with
// fewer than stuckRecoverySuccesses noise-UDP successes neither release
// noise-UDP's suppression nor reset its stuck count, and noise-UDP's
// successes before its last stuck-kill do not count; stuckRecoverySuccesses
// noise-UDP successes after it release noise-UDP.
func TestOtherTransportsSuccessesNeverReleaseAHeldOffProtocol(t *testing.T) {
	m := trackedManager()
	peer := stuckPeer()
	for i := 0; i < 2*stuckRecoverySuccesses; i++ {
		gossipSucceeds(m, peer, aether.ProtoNoise)
	}
	for i := 0; i < stickyStuckThreshold; i++ {
		m.noteStuckProto(peer, aether.ProtoNoise)
	}
	interleave(m, peer, stuckRecoverySuccesses-1)
	if !m.dialIsSuppressed(testNodeIDA, aether.ProtoNoise) {
		t.Fatalf("noise-UDP is released after %d successes on it interleaved with WebSocket's; it takes %d on noise-UDP", stuckRecoverySuccesses-1, stuckRecoverySuccesses)
	}
	if got := peer.stuckCount[aether.ProtoNoise]; got != stickyStuckThreshold {
		t.Fatalf("noise-UDP's stuck count is %d after WebSocket's successes, want %d", got, stickyStuckThreshold)
	}
	gossipSucceeds(m, peer, aether.ProtoNoise)
	if m.dialIsSuppressed(testNodeIDA, aether.ProtoNoise) {
		t.Fatalf("noise-UDP is still held off after %d successes on it since its last stuck-kill", stuckRecoverySuccesses)
	}
}

// Other transports' successes do not erase a protocol's stuck-kills below the
// threshold: after two noise-UDP stuck-kills and rounds of WebSocket successes
// with noise-UDP successes short of its recovery, a third noise-UDP stuck-kill
// holds noise-UDP off.
func TestOtherTransportsSuccessesKeepAProtocolsStuckKills(t *testing.T) {
	m := trackedManager()
	peer := stuckPeer()
	for i := 0; i < stickyStuckThreshold-1; i++ {
		m.noteStuckProto(peer, aether.ProtoNoise)
	}
	interleave(m, peer, stuckRecoverySuccesses-1)
	m.noteStuckProto(peer, aether.ProtoNoise)
	if !m.dialIsSuppressed(testNodeIDA, aether.ProtoNoise) {
		t.Fatalf("noise-UDP is not held off after %d stuck-kills; WebSocket's successes erased the earlier ones", stickyStuckThreshold)
	}
}
