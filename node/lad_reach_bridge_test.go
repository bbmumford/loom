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

// The bridge names every advertised transport by its aether name, the name
// directory's projection, forwarder.go's 6PN filter, the cross-origin
// classification and bestAddress all read, so a reach record built here is
// read by every consumer as the transport that was advertised, the TLS
// bootstrap as "tls".
func TestReachAddrsFromPBNamesEveryTransportByItsAetherProtocol(t *testing.T) {
	cases := []struct {
		in   swarmpb.Address_Transport
		want aether.Protocol
	}{
		{swarmpb.Address_NOISE, aether.ProtoNoise},
		{swarmpb.Address_WS, aether.ProtoWebSocket},
		{swarmpb.Address_GRPC, aether.ProtoGRPC},
		{swarmpb.Address_TLS, aether.ProtoTLS},
	}
	for _, tc := range cases {
		got := reachAddrsFromPB(testNodeIDA, []*swarmpb.Address{{Transport: tc.in, Host: "h.example", Port: 443}})
		if len(got) != 1 || got[0].Proto != tc.want.String() || aether.ParseProtocol(got[0].Proto) != tc.want {
			t.Errorf("reachAddrsFromPB(%v) = %+v, want Proto %q", tc.in, got, tc.want)
		}
	}
}

// 🔴 THE DEFECT THIS WAS WRITTEN AGAINST: an Address whose Transport is unset
// would otherwise be stored with a Proto that names no transport.
//
// Address_UNKNOWN is the enum's ZERO VALUE, so this needs no malice and no
// corruption — a producer that omits the field, or any build that does not set
// it, gets there by default. The resulting entry is undialable by every path
// while still counting as one of the peer's addresses.
func TestReachAddrsFromPBSkipsUnmappableTransports(t *testing.T) {
	in := []*swarmpb.Address{
		{Transport: swarmpb.Address_NOISE, Host: "fdaa:0:1234:a7b::2", Port: 41641, Scope: "private"},
		{Transport: swarmpb.Address_UNKNOWN, Host: "203.0.113.9", Port: 443, Scope: "public"},
		nil,
		{Transport: swarmpb.Address_WS, Host: "devices.orbtr.io", Port: 443, Scope: "public"},
	}

	got := reachAddrsFromPB(testNodeIDA, in)

	if len(got) != 2 {
		t.Fatalf("got %d addresses, want 2 (the noise and ws entries) — %+v", len(got), got)
	}
	for _, a := range got {
		if aether.ParseProtocol(a.Proto) == aether.ProtoUnknown {
			t.Fatalf("an address naming no transport was stored: %+v — it is "+
				"undialable by every path yet counts as one of the peer's "+
				"addresses, so the peer looks reachable and is not", a)
		}
	}

	// Control: the mappable entries are preserved intact, or "skip everything"
	// would satisfy the assertion above.
	if got[0].Proto != "noise" || got[0].Host != "fdaa:0:1234:a7b::2" || got[0].Port != 41641 {
		t.Fatalf("the noise entry was not preserved: %+v", got[0])
	}
	if got[1].Proto != "ws" || got[1].Host != "devices.orbtr.io" {
		t.Fatalf("the ws entry was not preserved: %+v", got[1])
	}
	if got[0].Scope != "private" || got[1].Scope != "public" {
		t.Fatalf("scope was not carried through: %q / %q", got[0].Scope, got[1].Scope)
	}
}

// An all-unmappable record must yield an empty slice, not a slice of blanks.
func TestReachAddrsFromPBReturnsEmptyRatherThanBlanks(t *testing.T) {
	got := reachAddrsFromPB(testNodeIDA, []*swarmpb.Address{
		{Transport: swarmpb.Address_UNKNOWN, Host: "203.0.113.9", Port: 443},
		{Transport: swarmpb.Address_Transport(99), Host: "203.0.113.10", Port: 443},
	})
	if len(got) != 0 {
		t.Fatalf("got %d addresses from an all-unmappable record, want 0 — %+v "+
			"(an unknown FUTURE enum value takes the same path as UNKNOWN, which "+
			"is what makes this forward-compatible rather than merely defensive)",
			len(got), got)
	}
}
