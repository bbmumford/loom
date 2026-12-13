/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"testing"

	aether "github.com/ORBTR/aether"
	swarmpb "github.com/bbmumford/swarm/proto/pb"
)

// The TLS bootstrap is one protocol from advertisement to path: an advertised
// bootstrap address is named "tls" by the address table and the reach bridge,
// the dialer tries aether.ProtoTLS last, the path a bootstrap session is
// registered as reads back as aether.ProtoTLS (so the walker's active set and
// the per-protocol keys see the bootstrap, not WebSocket), and it grades C.
func TestTheTLSBootstrapIsOneProtocolFromAdvertisementToPath(t *testing.T) {
	if got := protocolOrder[len(protocolOrder)-1]; got != aether.ProtoTLS {
		t.Fatalf("the last protocol tried is %v, want ProtoTLS", got)
	}
	if got := transportString(swarmpb.Address_TLS); aether.ParseProtocol(got) != aether.ProtoTLS {
		t.Errorf("the address table names an advertised bootstrap %q", got)
	}
	rs := reachAddrsFromPB(testNodeIDA, []*swarmpb.Address{{Transport: swarmpb.Address_TLS, Host: "seed.example", Port: 443}})
	if len(rs) != 1 || aether.ParseProtocol(rs[0].Proto) != aether.ProtoTLS {
		t.Errorf("the bridge's reach record for an advertised bootstrap is %+v", rs)
	}

	m := registerTestManager()
	m.addMultipathSession(testNodeIDB, wsSession(), aether.ProtoTLS)
	mgr, ok := m.GetMultipathManager(testNodeIDB)
	if !ok || mgr == nil {
		t.Fatal("no manager after the bootstrap path was added")
	}
	protos := pathProtos(mgr)
	if _, on := protos[aether.ProtoTLS]; !on || len(protos) != 1 {
		t.Errorf("the bootstrap's path reads back as %v, want only ProtoTLS", protos)
	}
	if g := GradeForProtocol(aether.ProtoTLS); g != GradeC {
		t.Errorf("GradeForProtocol(ProtoTLS) = %v, want C", g)
	}
}
