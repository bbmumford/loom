/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"testing"
	"time"

	aether "github.com/ORBTR/aether"
)

// snapshotUpgradeCandidates emits a probe for every higher-grade protocol a
// peer is NOT already carrying. Its "already active" set joins the multipath
// manager's path protocols and peer.transports, which records what the peer
// actually holds (a gossip connection the manager may not yet carry as a path),
// so a peer on its TLS bootstrap is never re-probed over the bootstrap.
//
// 🔑 THESE REUSE walkerManager/stablePeer FROM upgrade_walker_gates_test.go.
// A hand-rolled peer without a resolvable address makes bestAddress return ""
// for every protocol, so zero candidates are produced and every assertion here
// passes vacuously — including the ones that are supposed to fail.

// activePeer is stablePeer plus a set of live transports.
func activePeer(now time.Time, live ...aether.Protocol) *peerConn {
	p := stablePeer(now)
	p.transports = map[aether.Protocol]*transportConn{}
	for _, proto := range live {
		p.transports[proto] = &transportConn{protocol: proto, connectedAt: now.Add(-time.Minute)}
	}
	return p
}

func walkerTargets(t *testing.T, live ...aether.Protocol) map[aether.Protocol]bool {
	t.Helper()
	now := time.Now()
	m := walkerManager(t)
	m.peers[testNodeIDB] = activePeer(now, live...)

	got := m.snapshotUpgradeCandidates(now)
	if len(got) == 0 {
		t.Fatal("no upgrade candidates at all — the fixture is failing an upstream gate, " +
			"so every assertion in this file would pass without exercising the active set")
	}
	out := map[aether.Protocol]bool{}
	for _, c := range got {
		out[c.target] = true
	}
	return out
}

// 🔴 A LIVE TLS PATH MUST COUNT AS ACTIVE. Before the set came from
// peer.transports, a peer carrying TLS was probed for TLS again on every walk —
// a lateral same-protocol dial that registerMeshSession can only discard.
func TestALiveTLSPathIsNotProbedAgain(t *testing.T) {
	if walkerTargets(t, aether.ProtoTLS)[aether.ProtoTLS] {
		t.Error("the walker emitted a TLS probe for a peer already carrying a live TLS " +
			"path — ProtoTLS cannot appear in an aether-derived active set, so this " +
			"repeats on every walk for the life of the connection")
	}
}

// 🔬 THE CONTROL. An active set that swallowed everything would satisfy the
// test above while disabling the walker, so a protocol the peer LACKS must
// still be probed.
func TestAProtocolThePeerLacksIsStillProbed(t *testing.T) {
	got := walkerTargets(t, aether.ProtoTLS)
	if !got[aether.ProtoNoise] && !got[aether.ProtoQUIC] && !got[aether.ProtoGRPC] {
		t.Error("no probe was emitted for any protocol the peer lacks — the walker has " +
			"stopped proposing upgrades, so a peer stuck on a low-grade transport never " +
			"improves")
	}
}

// Every live transport is excluded, not just TLS: the change is about where the
// set comes from, so a multi-transport peer is what exercises it.
func TestEveryLiveTransportIsExcludedFromTheProbeSet(t *testing.T) {
	got := walkerTargets(t, aether.ProtoTLS, aether.ProtoWebSocket)
	for _, proto := range []aether.Protocol{aether.ProtoTLS, aether.ProtoWebSocket} {
		if got[proto] {
			t.Errorf("%s was probed although the peer already carries it", proto)
		}
	}
}
