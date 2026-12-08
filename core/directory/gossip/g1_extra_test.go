/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package gossip

import (
	"context"
	"encoding/binary"
	"encoding/json"
	sg "github.com/bbmumford/swarm/gossip"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestG1_NoG1CodecLeavesRegistrationOpen verifies that when a
// consumer wires a StateStore but NOT a G1Codec, the native G1
// handler does NOT install itself — leaving GossipMagic free for
// consumer-provided FrameHandlers, so a consumer with its own G1
// handler can install it.
func TestG1_NoG1CodecLeavesRegistrationOpen(t *testing.T) {
	store := newMemStateStore()
	engine := NewEngine(WithG1Store(store))

	// A consumer handler for GossipMagic should register cleanly —
	// without a G1Codec the native handler is NOT installed, so
	// GossipMagic is still free for consumer registration.
	err := engine.RegisterFrameKind(sg.GossipMagic, FrameHandlerFunc(
		func(_ context.Context, _ net.Conn, _ string) FrameAction { return FrameReturn }))
	if err != nil {
		t.Fatalf("expected sg.GossipMagic to be free when G1Codec not wired, got error: %v", err)
	}
}

// TestG1_SeenIDTrackingPassesThroughCodec verifies that when
// WithSeenIDTracking is enabled, the codec-reported SeenNodeIDs
// flow into GossipResult for the observer. Protects the liveness
// tracking path.
func TestG1_SeenIDTrackingPassesThroughCodec(t *testing.T) {
	store := newMemStateStore()

	var obsSeen []string
	var obsMu sync.Mutex
	engine := NewEngine(
		WithG1Store(store),
		WithG1Codec(jsonG1Codec{}),
		WithSeenIDTracking(true),
		WithG1ExchangeObserver(func(res GossipResult, _ string) {
			obsMu.Lock()
			obsSeen = append(obsSeen, res.SeenNodeIDs...)
			obsMu.Unlock()
		}),
	)

	a, b := newPipeConns()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	go func() { _ = engine.RunResponder(ctx, b, "peer-seen") }()

	body, err := jsonG1Codec{}.EncodeExchange(
		[][]byte{[]byte("rec")},
		nil,
	)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	// Append SeenNodeIDs directly via raw JSON so our test codec
	// populates DecodedExchange.SeenNodeIDs.
	// (jsonG1Codec doesn't embed SeenNodeIDs on Encode; we patch the
	// body by decoding, enriching, and re-encoding.)
	enriched, _ := patchJSONExchangeNodeIDs(body, []string{"seen-1", "seen-2"})

	writeG1Frame(t, a, enriched)
	_ = readG1Frame(t, a)

	for i := 0; i < 50; i++ {
		obsMu.Lock()
		got := len(obsSeen)
		obsMu.Unlock()
		if got >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	obsMu.Lock()
	defer obsMu.Unlock()
	if len(obsSeen) != 2 {
		t.Errorf("expected 2 seen node IDs, got %d: %v", len(obsSeen), obsSeen)
	}
}

// TestG1_SeenIDTrackingDisabledDropsIDs verifies that without the
// WithSeenIDTracking flag the seen-IDs field stays empty — keeps the
// default zero-overhead path for consumers that don't care about
// liveness.
func TestG1_SeenIDTrackingDisabledDropsIDs(t *testing.T) {
	store := newMemStateStore()

	var obsSeen atomic.Int32
	engine := NewEngine(
		WithG1Store(store),
		WithG1Codec(jsonG1Codec{}),
		// No WithSeenIDTracking - default false
		WithG1ExchangeObserver(func(res GossipResult, _ string) {
			obsSeen.Store(int32(len(res.SeenNodeIDs)))
		}),
	)

	a, b := newPipeConns()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	go func() { _ = engine.RunResponder(ctx, b, "peer-nosee") }()

	body, _ := jsonG1Codec{}.EncodeExchange([][]byte{[]byte("rec")}, nil)
	enriched, _ := patchJSONExchangeNodeIDs(body, []string{"x", "y"})
	writeG1Frame(t, a, enriched)
	_ = readG1Frame(t, a)

	time.Sleep(50 * time.Millisecond)
	if got := obsSeen.Load(); got != 0 {
		t.Errorf("expected 0 seen node IDs without tracking, got %d", got)
	}
}

// patchJSONExchangeNodeIDs rewrites a jsonExchange body to add
// NodeIDs — test-only helper so we don't have to special-case the
// test codec's Encode signature.
func patchJSONExchangeNodeIDs(body []byte, ids []string) ([]byte, error) {
	decoded, err := jsonG1Codec{}.DecodeExchange(body)
	if err != nil {
		return nil, err
	}
	enriched := jsonExchange{Records: decoded.Records, Meta: decoded.Meta, NodeIDs: ids}
	return json.Marshal(enriched)
}

// TestG1_KeepaliveZeroLengthIgnored verifies a zero-length G1 body
// is accepted as a keepalive and doesn't disturb the store.
func TestG1_KeepaliveZeroLengthIgnored(t *testing.T) {
	store := newMemStateStore()
	_ = store.Apply([]byte("rec"))
	applies := store.applies

	engine := NewEngine(
		WithG1Store(store),
		WithG1Codec(jsonG1Codec{}),
	)

	a, b := newPipeConns()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()

	go func() { _ = engine.RunResponder(ctx, b, "peer-ka") }()

	var hdr [6]byte
	binary.BigEndian.PutUint16(hdr[0:2], sg.GossipMagic)
	binary.BigEndian.PutUint32(hdr[2:6], 0)
	if _, err := a.Write(hdr[:]); err != nil {
		t.Fatalf("write keepalive: %v", err)
	}

	// Give it a moment to process
	time.Sleep(100 * time.Millisecond)

	if store.applies != applies {
		t.Errorf("keepalive must not trigger Apply calls, applies went %d → %d", applies, store.applies)
	}
}
