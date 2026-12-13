/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package directory

import (
	"testing"

	aether "github.com/ORBTR/aether"
	swarmpb "github.com/bbmumford/swarm/proto/pb"
)

// Both directories rank an address by the transport's aether name: Noise,
// WebSocket, gRPC, then the TLS bootstrap, lower first. A spelling that names
// no aether protocol, among them the names producers once wrote for these
// transports, ranks last, so it can never be dialled ahead of a known one.
func TestReachPriorityRanksTheAetherNames(t *testing.T) {
	order := []aether.Protocol{aether.ProtoNoise, aether.ProtoWebSocket, aether.ProtoGRPC, aether.ProtoTLS}
	for i := 1; i < len(order); i++ {
		if a, b := reachPriority(order[i-1].String()), reachPriority(order[i].String()); a >= b {
			t.Errorf("reachPriority(%q) = %d, not below reachPriority(%q) = %d", order[i-1], a, order[i], b)
		}
	}
	last := reachPriority(aether.ProtoTLS.String())
	for _, s := range []string{"", "smoke-signal", "udp", "noise-udp", "wss", "websocket", "http", "https", "gossip-tls"} {
		if p := reachPriority(s); p <= last {
			t.Errorf("reachPriority(%q) = %d, at or above the TLS bootstrap's %d", s, p, last)
		}
	}
}

// A swarm advertisement and a reach record naming the same transport project to
// the same Protocol and rank, so SwarmDirectory and LADDirectory agree on every
// address, the TLS bootstrap's included.
func TestSwarmAndReachProjectOneVocabulary(t *testing.T) {
	for _, c := range []struct {
		tr   swarmpb.Address_Transport
		want aether.Protocol
	}{
		{swarmpb.Address_NOISE, aether.ProtoNoise},
		{swarmpb.Address_WS, aether.ProtoWebSocket},
		{swarmpb.Address_GRPC, aether.ProtoGRPC},
		{swarmpb.Address_TLS, aether.ProtoTLS},
	} {
		got := transportString(c.tr)
		if aether.ParseProtocol(got) != c.want {
			t.Errorf("transportString(%v) = %q, want %q", c.tr, got, c.want)
		}
		if reachPriority(got) != reachPriority(c.want.String()) {
			t.Errorf("%v ranks %d from swarm and %d from reach", c.tr, reachPriority(got), reachPriority(c.want.String()))
		}
	}
}
