/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"sync"
	"testing"

	aether "github.com/ORBTR/aether"
	swarmpb "github.com/bbmumford/swarm/proto/pb"
)

// Covers the AddressTable accessors and transport mapping.

// Every advertised transport names its candidate by its aether name, the TLS
// bootstrap as "tls", and that name reads back as the same protocol, so the
// dialer, the cooldown keys and the reach records built from a candidate read
// it without a translation table. The zero value names no protocol, so an
// unset Transport is skipped rather than stored as a candidate.
func TestTransportStringNamesEveryEnumValueByItsAetherProtocol(t *testing.T) {
	cases := []struct {
		enum swarmpb.Address_Transport
		want aether.Protocol
	}{
		{swarmpb.Address_NOISE, aether.ProtoNoise},
		{swarmpb.Address_WS, aether.ProtoWebSocket},
		{swarmpb.Address_GRPC, aether.ProtoGRPC},
		{swarmpb.Address_TLS, aether.ProtoTLS},
		{swarmpb.Address_UNKNOWN, aether.ProtoUnknown},
	}
	for _, tc := range cases {
		got := transportString(tc.enum)
		if got != tc.want.String() || aether.ParseProtocol(got) != tc.want {
			t.Errorf("transportString(%v) = %q, want %q", tc.enum, got, tc.want)
		}
	}
}

// The address table and the swarm-to-reach bridge name an advertised address's
// transport alike, so peer.addresses and the LAD reach records carry one name
// for the same address.
func TestAddressTableAndBridgeNameTheBootstrapAlike(t *testing.T) {
	viaTable := transportString(swarmpb.Address_TLS)
	got := reachAddrsFromPB("node-a", []*swarmpb.Address{{Transport: swarmpb.Address_TLS, Host: "seed.example", Port: 443}})
	if len(got) != 1 || got[0].Proto != viaTable || viaTable != aether.ProtoTLS.String() {
		t.Fatalf("table names the bootstrap %q, bridge %+v; want both %q", viaTable, got, aether.ProtoTLS)
	}
}

// transportPriority is the address table's OWN scale and it is INVERTED
// relative to directory's reachPriority: here higher wins and onRecord sorts
// with `>`; there lower wins and Reach sorts with `<`. Both are internally
// consistent, they live in different packages, and nothing catches a reader
// who carries the intuition across.
func TestTransportPriorityIsHigherIsBetterAndRanksNoiseFirst(t *testing.T) {
	noise := transportPriority(aether.ProtoNoise.String())
	ws := transportPriority(aether.ProtoWebSocket.String())
	grpc := transportPriority(aether.ProtoGRPC.String())
	tls := transportPriority(aether.ProtoTLS.String())
	unknown := transportPriority("smoke-signal")

	if noise <= ws || ws <= grpc || grpc <= tls {
		t.Fatalf("priority order is noise=%d ws=%d grpc=%d tls=%d — want "+
			"strictly descending (higher dials first)", noise, ws, grpc, tls)
	}
	if unknown >= tls {
		t.Fatalf("an unrecognised transport ranks %d, at or above the TLS "+
			"bootstrap's %d — it would be dialled ahead of a known one", unknown, tls)
	}
	for _, old := range []string{"noise-udp", "udp", "websocket", "wss", "http", "https"} {
		if p := transportPriority(old); p != unknown {
			t.Errorf("transportPriority(%q) = %d, want the unknown rank %d", old, p, unknown)
		}
	}
}

// All must return a DEEP copy. It is called while other goroutines hold the
// table, so a caller that mutates the result must not be able to corrupt the
// live index — and the inner slices are the easy half to get wrong.
func TestAllReturnsADeepCopy(t *testing.T) {
	at := &AddressTable{byNode: map[string][]DialCandidate{
		testNodeIDA: {{NodeID: testNodeIDA, Transport: "noise", Host: "fdaa:0:1234:a7b::2", Port: 41641}},
	}}

	snap := at.All()
	if len(snap) != 1 || len(snap[testNodeIDA]) != 1 {
		t.Fatalf("premise wrong: snapshot did not contain the seeded entry: %+v", snap)
	}

	// Mutate both levels of the returned structure.
	snap[testNodeIDA][0].Host = "corrupted"
	snap["injected"] = []DialCandidate{{NodeID: "injected"}}

	live := at.All()
	if live[testNodeIDA][0].Host != "fdaa:0:1234:a7b::2" {
		t.Fatalf("mutating the snapshot changed the live table: host is now %q — "+
			"All shares its inner slices, so any caller can corrupt the dial "+
			"index for every peer", live[testNodeIDA][0].Host)
	}
	if _, injected := live["injected"]; injected {
		t.Fatal("a key added to the snapshot appeared in the live table")
	}
}

func TestAllOnAnEmptyTableIsSafe(t *testing.T) {
	at := &AddressTable{}
	if got := at.All(); len(got) != 0 {
		t.Fatalf("All on an empty table returned %d entries", len(got))
	}
}

// The wake callback and router handles are set and read under separate locks
// from the record path, precisely so PeerRecord ingest never blocks on
// registration state. Round-trip plus detach.
func TestWakeCallbackRoundTripsAndDetaches(t *testing.T) {
	at := &AddressTable{}
	if at.wakeCallback() != nil {
		t.Fatal("a fresh table already has a wake callback")
	}

	var mu sync.Mutex
	calls := 0
	at.SetWakeCallback(func() { mu.Lock(); calls++; mu.Unlock() })

	cb := at.wakeCallback()
	if cb == nil {
		t.Fatal("SetWakeCallback did not register — the upgrade walker would " +
			"never be woken by a fresh Tier-0 address and would wait for its " +
			"30s ticker instead")
	}
	cb()
	mu.Lock()
	got := calls
	mu.Unlock()
	if got != 1 {
		t.Fatalf("the registered callback ran %d times, want 1", got)
	}

	at.SetWakeCallback(nil)
	if at.wakeCallback() != nil {
		t.Fatal("passing nil did not detach the callback — the documented way " +
			"to unwire it does not work")
	}
}

func TestRouterRoundTripsAndDefaultsToNil(t *testing.T) {
	at := &AddressTable{}
	if at.Router() != nil {
		t.Fatal("a fresh table already has a router")
	}
	// nil is the documented detached state; setting it must stay a no-op
	// rather than panicking, since InitSwarm may run before routing exists.
	at.SetRouter(nil)
	if at.Router() != nil {
		t.Fatal("SetRouter(nil) produced a non-nil router")
	}
}
