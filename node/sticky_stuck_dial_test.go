/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import "testing"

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
		m.noteStuckProto(peer, ProtoNoiseUDP)
	}
	if !m.tryDial(testNodeIDA, ProtoNoiseUDP) {
		t.Fatalf("%d stuck-kills held noise-UDP off; it takes %d", stickyStuckThreshold-1, stickyStuckThreshold)
	}
	m.noteStuckProto(peer, ProtoNoiseUDP)
	if m.tryDial(testNodeIDA, ProtoNoiseUDP) {
		t.Fatalf("noise-UDP is still dialled after %d stuck-kills within the window", stickyStuckThreshold)
	}
	if !m.dialIsSuppressed(testNodeIDA, ProtoNoiseUDP) {
		t.Fatal("dialIsSuppressed does not report the held-off protocol")
	}
	if !m.tryDial(testNodeIDA, ProtoWebSocket) {
		t.Fatal("the peer's WebSocket transport is held off by noise-UDP's stuck-kills")
	}
	if !m.tryDial(testNodeIDB, ProtoNoiseUDP) {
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
		m.noteStuckProto(peer, ProtoNoiseUDP)
		m.noteStuckProto(peer, ProtoWebSocket)
	}
	if !m.tryDial(testNodeIDA, ProtoNoiseUDP) {
		t.Fatal("a same-region same-origin peer's noise-UDP is held off")
	}
	if m.tryDial(testNodeIDA, ProtoWebSocket) {
		t.Fatal("the same peer's WebSocket transport is not held off after its stuck-kills")
	}
}

// Sustained successful gossip on the protocol (noteStuckRecovery past
// stuckRecoverySuccesses) releases it at once.
func TestRecoveryReleasesAHeldOffProtocol(t *testing.T) {
	m := trackedManager()
	peer := stuckPeer()
	for i := 0; i < stickyStuckThreshold; i++ {
		m.noteStuckProto(peer, ProtoNoiseUDP)
	}
	if m.tryDial(testNodeIDA, ProtoNoiseUDP) {
		t.Fatal("noise-UDP is not held off after its stuck-kills")
	}
	peer.successCount += stuckRecoverySuccesses
	m.noteStuckRecovery(peer, ProtoNoiseUDP)
	if !m.tryDial(testNodeIDA, ProtoNoiseUDP) {
		t.Fatal("noise-UDP is still held off after the peer recovered on it")
	}
}
