/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package gossip

import (
	"context"
	"encoding/binary"
	"errors"
	sg "github.com/bbmumford/swarm/gossip"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// pipeConn wraps a net.Pipe pair as bidirectional net.Conn for the
// responder tests. One side writes frames, the other reads them.
func newPipeConns() (net.Conn, net.Conn) { return net.Pipe() }

// writeMagic puts a 2-byte magic on the wire so the responder's read
// loop wakes up and dispatches.
func writeMagic(t *testing.T, conn net.Conn, magic uint16) {
	t.Helper()
	var buf [2]byte
	binary.BigEndian.PutUint16(buf[:], magic)
	if _, err := conn.Write(buf[:]); err != nil {
		t.Fatalf("write magic: %v", err)
	}
}

// TestRegisterFrameKind_CustomHandler verifies a consumer-registered
// frame kind fires on matching magic.
func TestRegisterFrameKind_CustomHandler(t *testing.T) {
	const customMagic uint16 = 0xABCD
	engine := NewEngine()

	var called atomic.Int32
	err := engine.RegisterFrameKind(customMagic, FrameHandlerFunc(
		func(_ context.Context, _ net.Conn, _ string) FrameAction {
			called.Add(1)
			return FrameReturn
		}))
	if err != nil {
		t.Fatalf("register: %v", err)
	}

	a, b := newPipeConns()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	go func() {
		writeMagic(t, a, customMagic)
	}()

	if err := engine.RunResponder(ctx, b, "peer-1"); err != nil {
		t.Fatalf("RunResponder: %v", err)
	}
	if got := called.Load(); got != 1 {
		t.Fatalf("handler called %d times, want 1", got)
	}
}

// TestRegisterFrameKind_DuplicateRejected ensures two handlers can't
// claim the same magic — catches consumer wiring errors early.
func TestRegisterFrameKind_DuplicateRejected(t *testing.T) {
	const m uint16 = 0xABCD
	engine := NewEngine()
	if err := engine.RegisterFrameKind(m, FrameHandlerFunc(
		func(_ context.Context, _ net.Conn, _ string) FrameAction { return FrameContinue })); err != nil {
		t.Fatalf("first register: %v", err)
	}
	if err := engine.RegisterFrameKind(m, FrameHandlerFunc(
		func(_ context.Context, _ net.Conn, _ string) FrameAction { return FrameContinue })); err == nil {
		t.Fatalf("duplicate register: expected error")
	}
}

// TestRunResponder_UnknownMagic exits with an error when a peer sends
// a magic no handler recognises.
func TestRunResponder_UnknownMagic(t *testing.T) {
	engine := NewEngine()
	a, b := newPipeConns()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	go func() {
		writeMagic(t, a, 0x9999) // no handler registered
	}()

	err := engine.RunResponder(ctx, b, "peer-1")
	if err == nil {
		t.Fatalf("expected unknown-magic error, got nil")
	}
}

// TestRunResponder_EventBus: a GB digest that differs from the responder's in
// two buckets reaches SubscribeEvents as one EventDigestBucketMismatch naming
// the peer and the diverging count.
func TestRunResponder_EventBus(t *testing.T) {
	engine := NewEngine(WithBucketFingerprintProvider(fixedBuckets(0xAABB)))
	events := make(chan GossipEvent, 8)
	engine.SubscribeEvents(events)

	a, b := newPipeConns()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	go func() {
		if err := sg.WriteBucketDigest(a, []uint64{0xAABB, 1, 0xAABB, 2}, 0); err != nil {
			t.Errorf("write digest: %v", err)
		}
		// Drain the responder's reply so its Write doesn't block mid-frame.
		_, _ = io.Copy(io.Discard, a)
	}()

	go func() { _ = engine.RunResponder(ctx, b, "peer-1") }()

	select {
	case ev := <-events:
		if ev.Kind != EventDigestBucketMismatch {
			t.Fatalf("expected EventDigestBucketMismatch, got %v", ev.Kind)
		}
		if ev.PeerNodeID != "peer-1" {
			t.Fatalf("peer = %q, want peer-1", ev.PeerNodeID)
		}
		if ev.Records != 2 {
			t.Fatalf("diverging buckets = %d, want 2", ev.Records)
		}
	case <-ctx.Done():
		t.Fatalf("no event within deadline")
	}
}

// fixedBuckets is a BucketFingerprintProvider whose every bucket digests to
// one constant.
type fixedBuckets uint64

func (f fixedBuckets) Fingerprint() uint64 { return uint64(f) }

func (f fixedBuckets) BucketDigest(n uint16) []uint64 {
	out := make([]uint64, n)
	for i := range out {
		out[i] = uint64(f)
	}
	return out
}

// TestDefaultFatalClassifier covers the common error surfaces the
// library uses.
func TestDefaultFatalClassifier(t *testing.T) {
	cases := []struct {
		name  string
		err   error
		fatal bool
	}{
		{"nil", nil, false},
		{"EOF", errors.New("EOF"), true},
		{"connection reset by peer", errors.New("read tcp: connection reset by peer"), true},
		{"broken pipe", errors.New("write tcp: broken pipe"), true},
		{"use of closed network connection", errors.New("use of closed network connection"), true},
		{"transient i/o", errors.New("i/o error: temporary"), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := defaultFatalClassifier(c.err); got != c.fatal {
				t.Fatalf("got %v, want %v", got, c.fatal)
			}
		})
	}
}
