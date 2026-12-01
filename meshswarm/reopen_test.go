/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package meshswarm

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ORBTR/aether"
	"github.com/ORBTR/aether/adapter"
	"github.com/bbmumford/loom/core/streams"
	"github.com/bbmumford/swarm"
)

// reopenPair is two byte-stream sessions over a real TCP connection: A is vl1_aaa,
// the lower NodeID, B vl1_bbb.
func reopenPair(t *testing.T) (*adapter.TCPSession, *adapter.TCPSession) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := ln.Close(); err != nil {
			t.Errorf("ln.Close: %v", err)
		}
	}()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	a, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	b := <-accepted
	opts := aether.DefaultSessionOptions()
	sa := adapter.NewTCPSession(a, "vl1_aaa", "vl1_bbb", aether.ProtoTCP, opts)
	sb := adapter.NewTCPSession(b, "vl1_bbb", "vl1_aaa", aether.ProtoTCP, opts)
	t.Cleanup(func() {
		_ = sa.Close()
		_ = sb.Close()
	})
	return sa, sb
}

// reopenStreams opens cfg's ID on opener and claims it on claimer.
func reopenStreams(t *testing.T, opener, claimer aether.Session, cfg aether.StreamConfig) (aether.Stream, aether.Stream) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	claimed := make(chan aether.Stream, 1)
	go func() {
		st, _ := claimer.AcceptStreamByID(ctx, cfg.StreamID)
		claimed <- st
	}()
	st, err := opener.OpenStream(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	peer := <-claimed
	if peer == nil {
		t.Fatalf("stream %d was not claimed", cfg.StreamID)
	}
	return st, peer
}

// floodToOverrun sends from st until its Send names the peer's overrun, with the
// peer's consumer not yet reading.
func floodToOverrun(t *testing.T, st aether.Stream) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	msg := make([]byte, 64*1024)
	for range 200 {
		if err := st.Send(ctx, msg); err != nil {
			if !errors.Is(err, aether.ErrStreamOverrun) {
				t.Fatalf("Send err = %v, want overrun", err)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the flood never overran the queue")
}

// typedEndStream parks Receive until end is closed, then answers err.
type typedEndStream struct {
	fakeStream
	end chan struct{}
	err error
}

func (s *typedEndStream) Receive(ctx context.Context) ([]byte, error) {
	select {
	case <-s.end:
		return nil, s.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func reopenWaitFor(t *testing.T, msg string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal(msg)
}

// swarmPair attaches a swarm transport to each end of a stream that overran.
func swarmPair(t *testing.T) (ta, tb *Transport, sa, sb *adapter.TCPSession, st aether.Stream, peer aether.Stream) {
	t.Helper()
	sa, sb = reopenPair(t)
	st, peer = reopenStreams(t, sa, sb, StreamConfig())
	ta = New(swarm.NodeID("vl1_aaa"))
	tb = New(swarm.NodeID("vl1_bbb"))
	t.Cleanup(ta.Stop)
	t.Cleanup(tb.Stop)
	return ta, tb, sa, sb, st, peer
}

// A typed reset of the swarm stream takes the peer out while the stream is gone and
// brings it back on the next generation, with frames crossing it both ways. The reopen
// callback fires for the anti-entropy probe that repairs what the reset lost.
func TestSwarmTransportReopensAfterATypedReset(t *testing.T) {
	ta, tb, sa, sb, st, peer := swarmPair(t)
	var leftA, joinedA, reopenedA, framesAtB, framesAtA atomic.Int64
	ta.OnPeerLeave(func(swarm.NodeID) { leftA.Add(1) })
	ta.OnPeerJoin(func(swarm.NodeID) { joinedA.Add(1) })
	ta.OnStreamReopened(func(swarm.NodeID) { reopenedA.Add(1) })
	ta.OnReceive(func(_ swarm.NodeID, f []byte) {
		if len(f) == 1 {
			framesAtA.Add(1)
		}
	})
	tb.OnReceive(func(_ swarm.NodeID, f []byte) {
		if len(f) == 1 {
			framesAtB.Add(1)
		}
	})
	floodToOverrun(t, st)
	ta.AcceptPeer("vl1_bbb", sa, st)
	tb.AcceptPeer("vl1_aaa", sb, peer)

	reopenWaitFor(t, "the transport never brought the peer back", func() bool {
		return reopenedA.Load() == 1 && len(ta.Peers()) == 1 && len(tb.Peers()) == 1
	})
	if leftA.Load() == 0 {
		t.Fatal("the peer stayed in the engine with no stream to carry a frame")
	}
	if joinedA.Load() < 2 {
		t.Fatalf("joined %d times, want the attach and the reopen", joinedA.Load())
	}
	reopenWaitFor(t, "a frame did not cross the new stream to the claimer", func() bool {
		_ = ta.Send("vl1_bbb", []byte("x"))
		return framesAtB.Load() > 0
	})
	reopenWaitFor(t, "a frame did not cross the new stream to the opener", func() bool {
		_ = tb.Send("vl1_aaa", []byte("y"))
		return framesAtA.Load() > 0
	})
}

// heldOpenSession holds OpenStream until release closes, so a reopen stays under way.
type heldOpenSession struct {
	aether.Session
	release chan struct{}
}

func (s *heldOpenSession) IsClosed() bool { return false }

func (s *heldOpenSession) OpenStream(ctx context.Context, cfg aether.StreamConfig) (aether.Stream, error) {
	select {
	case <-s.release:
		return &fakeStream{id: cfg.StreamID, frames: make(chan []byte, 1)}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// While the swarm stream is being reopened the peer is no peer: Peers leaves it out
// and Send and Broadcast answer ErrPeerNotRegistered. It comes back with the stream.
func TestASwarmPeerIsNotAPeerWhileItsStreamReopens(t *testing.T) {
	sess := &heldOpenSession{release: make(chan struct{})}
	tp := New(swarm.NodeID("a"))
	defer tp.Stop()
	st := &typedEndStream{end: make(chan struct{}), err: aether.ErrStreamOverrun}
	tp.AcceptPeer("p", sess, st)
	if len(tp.Peers()) != 1 {
		t.Fatalf("peers = %v before the reset", tp.Peers())
	}
	close(st.end)
	reopenWaitFor(t, "the peer stayed listed with no stream", func() bool { return len(tp.Peers()) == 0 })
	if err := tp.Send("p", []byte("x")); !errors.Is(err, ErrPeerNotRegistered) {
		t.Fatalf("Send during the reopen err = %v", err)
	}
	if err := tp.Broadcast([]byte("x")); !errors.Is(err, ErrPeerNotRegistered) {
		t.Fatalf("Broadcast during the reopen err = %v", err)
	}
	close(sess.release)
	reopenWaitFor(t, "the peer did not come back with its stream", func() bool { return len(tp.Peers()) == 1 })
	if err := tp.Send("p", []byte("x")); err != nil {
		t.Fatalf("Send after the reopen err = %v", err)
	}
}

// A plain end of the swarm stream tears the peer down, with no reopen.
func TestSwarmTransportLeavesOnAnOrdinaryStreamEnd(t *testing.T) {
	ta, _, sa, _, st, peer := swarmPair(t)
	var reopened atomic.Int64
	ta.OnStreamReopened(func(swarm.NodeID) { reopened.Add(1) })
	ta.AcceptPeer("vl1_bbb", sa, st)
	if err := peer.Reset(aether.ResetCancel); err != nil {
		t.Fatal(err)
	}
	reopenWaitFor(t, "the peer stayed after a plain RESET", func() bool { return len(ta.Peers()) == 0 })
	if err := ta.Send("vl1_bbb", []byte("x")); !errors.Is(err, ErrPeerNotRegistered) {
		t.Fatalf("Send err = %v", err)
	}
	// Past the opener's first wait, an entry still held would be a reopen under way.
	time.Sleep(2 * streams.ReopenMin)
	ta.mu.RLock()
	_, held := ta.peers["vl1_bbb"]
	ta.mu.RUnlock()
	if held || reopened.Load() != 0 {
		t.Fatalf("after an ordinary end: entry held %v, reopened %d", held, reopened.Load())
	}
}

// Registering a peer again on the session it is attached on keeps the stream it has,
// where a second OpenStream of the ID would be refused.
func TestRegisterPeerTwiceOnOneSessionKeepsItsStream(t *testing.T) {
	sa, sb := reopenPair(t)
	ta := New(swarm.NodeID("vl1_aaa"))
	t.Cleanup(ta.Stop)
	_ = sb
	ctx := context.Background()
	if err := ta.RegisterPeer(ctx, "vl1_bbb", sa); err != nil {
		t.Fatal(err)
	}
	ta.mu.RLock()
	first := ta.peers["vl1_bbb"].stream
	ta.mu.RUnlock()
	if err := ta.RegisterPeer(ctx, "vl1_bbb", sa); err != nil {
		t.Fatalf("second RegisterPeer: %v", err)
	}
	ta.mu.RLock()
	second := ta.peers["vl1_bbb"].stream
	ta.mu.RUnlock()
	if first != second {
		t.Fatal("the second RegisterPeer replaced the stream")
	}
}

// blockingSendStream's Send waits for its context, as a stalled session's does.
type blockingSendStream struct{ fakeStream }

func (s *blockingSendStream) Send(ctx context.Context, _ []byte) error {
	<-ctx.Done()
	return ctx.Err()
}

// One stalled peer holds a swarm Send for a bounded time, because the engine fans out
// with repeated Send.
func TestSwarmSendIsBoundedOnAStalledStream(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out sendTimeout")
	}
	tp := New(swarm.NodeID("self"))
	defer tp.Stop()
	st := &blockingSendStream{fakeStream: fakeStream{id: 100, frames: make(chan []byte, 1)}}
	tp.AcceptPeer("p", nil, st)
	start := time.Now()
	err := tp.Send("p", []byte("x"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Send err = %v", err)
	}
	if took := time.Since(start); took < sendTimeout || took > sendTimeout+10*time.Second {
		t.Fatalf("Send returned after %v, want about %v", took, sendTimeout)
	}
}

// closingResetStream records Close and Reset, ending Receive at once.
type closingResetStream struct {
	fakeStream
	closes, resets atomic.Int32
}

func (s *closingResetStream) Close() error { s.closes.Add(1); return nil }

func (s *closingResetStream) Reset(aether.ResetReason) error { s.resets.Add(1); return nil }

func (s *closingResetStream) Receive(ctx context.Context) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// A swarm peer's teardown stops reading its stream, so it leaves through
// CloseAbandoned: closed, then reset once read off, the reset being what returns the
// peer's credit for unread messages.
func TestSwarmTeardownAbandonsTheStream(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out the abandoned drain")
	}
	tp := New(swarm.NodeID("self"))
	defer tp.Stop()
	st := &closingResetStream{fakeStream: fakeStream{id: 100}}
	tp.AcceptPeer("p", nil, st)
	tp.UnregisterPeer("p")
	reopenWaitFor(t, "the stream was not reset after its close", func() bool {
		return st.closes.Load() >= 1 && st.resets.Load() >= 1
	})
}
