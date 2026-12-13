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

// COVERAGE of dedupRejectAtFor (dedup_reject.go:53), which was 0.0%, plus the
// eviction and clear paths around it.
//
// 🔴 WHAT THIS TABLE DECIDES. A non-zero entry here SUPPRESSES a dial
// (mesh_connection.go:1239, multipath_dial.go:325). Too broad a key and a peer
// becomes undialable over a protocol that was never rejected; too narrow, or a
// read/write key mismatch, and the dedup never fires at all. Both failures are
// silent — one shows up as an unreachable peer, the other as a dial loop.
//
// 🔑 READ AND WRITE MUST AGREE ON THE KEY, AND THEY DO. Writers use
// session.Protocol().String(); readers use the dialled protocol's String()
// (mesh_connection.go, multipath_dial.go). Both are the protocol's aether name,
// the same namespace RecordPathSuccess keys on (see path_score_keying_test.go),
// so the table is self-consistent and one protocol has one key everywhere.

func dedupFixture() *ConnectionManager {
	return &ConnectionManager{dedupRejectAt: map[string]time.Time{}}
}

// The composite key is what keeps the protocols independent. Keyed by nodeID
// alone, a WS dedup-reject blanket-blocks noise-UDP upgrade dials for the full
// 3-minute cooldown. The protocols must not see each other's rejects.
func TestARejectOnOneProtocolDoesNotSuppressAnother(t *testing.T) {
	m := dedupFixture()
	const peer = "peer-a"

	m.recordDedupRejectLocked(peer, aether.ProtoWebSocket.String())

	if m.dedupRejectAtFor(peer, aether.ProtoWebSocket.String()).IsZero() {
		t.Fatal("fixture wrong: the websocket reject was not recorded, so this test " +
			"cannot distinguish per-protocol keying from no keying at all")
	}
	if got := m.dedupRejectAtFor(peer, aether.ProtoNoise.String()); !got.IsZero() {
		t.Errorf("a websocket reject also suppressed noise-udp (stamped %v) — this is the "+
			"pre-L3-#11 behaviour, where one protocol's reject blanket-blocks upgrade "+
			"dials on every other for the full cooldown", got)
	}
}

// The TLS bootstrap and the WebSocket path ride the same TCP-family adapter but
// are distinct protocols with distinct names, so a dedup reject on the
// bootstrap leaves WebSocket dials to the same peer unsuppressed, as the dial
// cooldown ladder does (dial_suppression_test.go).
func TestATLSBootstrapRejectDoesNotSuppressWebSocket(t *testing.T) {
	tlsTag := aether.ProtoTLS.String()
	wsTag := aether.ProtoWebSocket.String()
	if tlsTag == wsTag {
		t.Fatalf("ProtoTLS and ProtoWebSocket share the dedup tag %q", tlsTag)
	}
	m := dedupFixture()
	m.recordDedupRejectLocked("peer-a", tlsTag)
	if m.dedupRejectAtFor("peer-a", tlsTag).IsZero() {
		t.Fatal("fixture wrong: the TLS bootstrap reject was not recorded")
	}
	if got := m.dedupRejectAtFor("peer-a", wsTag); !got.IsZero() {
		t.Errorf("a TLS bootstrap reject suppressed WebSocket (stamped %v)", got)
	}
}

// clearDedupRejectAllForPeer runs when a session registers successfully: every
// stale reject for that peer must go, on every protocol. Leaving one behind
// keeps suppressing dials on a peer that is demonstrably reachable.
func TestASuccessfulRegistrationClearsEveryProtocolForThatPeer(t *testing.T) {
	m := dedupFixture()
	const peer = "peer-a"
	for _, p := range []aether.Protocol{aether.ProtoNoise, aether.ProtoQUIC, aether.ProtoWebSocket, aether.ProtoGRPC, aether.ProtoTLS} {
		m.recordDedupRejectLocked(peer, p.String())
	}
	if len(m.dedupRejectAt) != 5 {
		t.Fatalf("fixture wrong: %d entries, want 5 distinct protocol buckets", len(m.dedupRejectAt))
	}

	m.clearDedupRejectAllForPeer(peer)

	if n := len(m.dedupRejectAt); n != 0 {
		t.Errorf("%d reject entries survived a successful registration — dials stay "+
			"suppressed against a peer that has just proved it is reachable", n)
	}
}

// 🔴 THE SEPARATOR EARNS ITS KEEP. The clear is a PREFIX match on nodeID+"|".
// Without the "|" in the prefix, clearing "peer-a" would also clear "peer-ab",
// silently discarding a different peer's cooldown and re-opening the dial loop
// the reject exists to stop.
//
// 🔬 The fixture is anti-correlated on purpose: one node ID is a strict prefix
// of the other. With two unrelated IDs this test passes whether or not the
// separator is there, and proves nothing.
func TestClearingOnePeerDoesNotClearAPeerWhoseIDExtendsIt(t *testing.T) {
	m := dedupFixture()
	m.recordDedupRejectLocked("peer-a", "ws")
	m.recordDedupRejectLocked("peer-ab", "ws") // strict extension of the first

	m.clearDedupRejectAllForPeer("peer-a")

	if !m.dedupRejectAtFor("peer-a", "ws").IsZero() {
		t.Error("the targeted peer's entry survived its own clear")
	}
	if m.dedupRejectAtFor("peer-ab", "ws").IsZero() {
		t.Error("clearing \"peer-a\" also cleared \"peer-ab\" — the prefix match is not " +
			"anchored on the separator, so one peer registering discards the cooldown of " +
			"every peer whose ID extends its own")
	}
}

// eviction: a stale entry must be reclaimed, or the map grows without
// bound across a churning fleet.
func TestRecordingARejectEvictsEntriesPastTheTTL(t *testing.T) {
	m := dedupFixture()
	m.dedupRejectAt["ancient|ws"] = time.Now().Add(-dedupRejectEvictTTL - time.Minute)

	m.recordDedupRejectLocked("peer-a", "ws")

	if _, still := m.dedupRejectAt["ancient|ws"]; still {
		t.Error("an entry older than the eviction TTL survived — the table grows without " +
			"bound across a fleet whose node IDs churn")
	}
	if m.dedupRejectAtFor("peer-a", "ws").IsZero() {
		t.Error("the new reject was lost during eviction")
	}
}

// 🔴 THE HALF OF EVICTION THAT COULD DO HARM, and the reason the previous test
// is not enough on its own. dedup_reject.go:11 claims the TTL is "far past any
// cooldown window, so eviction never drops a live-cooldown entry". Dropping one
// would silently re-open the dial loop the reject exists to suppress — the
// eviction would look like it was working while quietly defeating the feature.
//
// 🔬 Anti-correlated with the test above: that one asserts an entry DOES go,
// this one that a different entry does NOT. An eviction rule that fired on
// everything would pass the first test alone.
func TestEvictionDoesNotDropAnEntryStillInsideItsCooldown(t *testing.T) {
	const observedCooldown = 3 * time.Minute // the window named in dedup_reject.go:21
	if dedupRejectEvictTTL <= observedCooldown {
		t.Fatalf("premise broken: eviction TTL %v is not past the %v cooldown, so eviction "+
			"can drop entries that are still suppressing dials", dedupRejectEvictTTL, observedCooldown)
	}
	m := dedupFixture()
	m.dedupRejectAt["peer-b|ws"] = time.Now().Add(-observedCooldown + time.Second)

	m.recordDedupRejectLocked("peer-a", "ws")

	if m.dedupRejectAtFor("peer-b", "ws").IsZero() {
		t.Errorf("an entry only %v old was evicted despite a %v TTL — a peer still inside "+
			"its cooldown had the suppression lifted, re-opening the dial loop",
			observedCooldown, dedupRejectEvictTTL)
	}
}

// Both readers must tolerate the map never having been created. recordDedup
// lazily allocates it, so every read before the first write sees nil.
//
// 🔬 A SURVIVING MUTANT THAT IS NOT A TEST GAP. Deleting the
// `if m.dedupRejectAt == nil` guard in dedupRejectAtFor leaves every test here
// green — correctly. Reading a nil map in Go yields the zero value and ranging
// one is a no-op, so both guards are REDUNDANT rather than load-bearing, and
// no test can kill their removal because removing them changes no behaviour.
//
// Recorded because the alternative readings are both wrong and both tempting:
// treating it as a hole invites a test that cannot exist, and leaving it
// unremarked lets a later reader assume the guards are what make this path
// safe. They are not — Go's map semantics are. The guards stay: they cost
// nothing and they state the intent.
func TestDedupRejectReadersTolerateAnUnallocatedTable(t *testing.T) {
	m := &ConnectionManager{} // dedupRejectAt is nil

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("a dedup-reject read panicked on an unallocated table: %v — every "+
				"read before the first reject takes this path", r)
		}
	}()

	if got := m.dedupRejectAtFor("peer-a", "ws"); !got.IsZero() {
		t.Errorf("dedupRejectAtFor on a nil table = %v, want the zero time (no reject "+
			"recorded); a non-zero value here suppresses a dial that was never rejected", got)
	}
	m.clearDedupRejectAllForPeer("peer-a")
}
