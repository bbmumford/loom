/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package streams

import (
	"context"
	"errors"
	"time"

	"github.com/ORBTR/aether"
)

// Pacing of a stream's reopen on the side that opens it. The first open waits the
// minimum so the peer's consumer can read what the old stream's queue still holds
// and claim the ID; each open in a row doubles the wait, because a peer whose consumer
// is not yet claiming answers RESET(ResetRefused) through serveUnclaimedStream, and a
// peer that does not run the consumer at all keeps answering it for the session's
// life, which the maximum holds to one OPEN per session in that time. A generation
// that lived past ReopenHealthy says the peer claims, so the next reopen starts
// from the minimum again.
const (
	ReopenMin     = 250 * time.Millisecond
	ReopenMax     = 30 * time.Second
	ReopenHealthy = 2 * ReopenMax
)

// TypedEnd reports whether err from Send or Receive is a stream reset with a
// typed reason (aether.ErrStreamOverrun, aether.ErrStreamRefused): the stream's ID
// has left both ends and the session stays up, so its consumer opens the stream
// again. On Noise and on byte-stream sessions alike they come after everything the
// stream's queue held, so nothing the peer delivered is behind this error.
func TypedEnd(err error) bool {
	return errors.Is(err, aether.ErrStreamOverrun) || errors.Is(err, aether.ErrStreamRefused)
}

// Reopener establishes a stream with a fixed ID again on a live session, in
// the role that opened or claimed it the first time: the opener calls OpenStream
// and the other side AcceptStreamByID. BidiRPC's readLoop, meshswarm.Transport's
// readLoop and AcceptMeshConnection's gossip loops (in loom's node package) hold one
// each, built by NewReopener. Not safe for concurrent use; each consumer's one reader
// goroutine uses its own.
type Reopener struct {
	session aether.Session
	opens   bool
	cfg     aether.StreamConfig
	wait    time.Duration // the opener's next wait; zero starts at ReopenMin
	opened  time.Time     // when the opener last opened a generation
}

// NewReopener returns the reopener of the stream cfg describes on session: opens says
// this side opened the stream the first time (and so opens it again) rather than
// claiming it with AcceptStreamByID.
func NewReopener(session aether.Session, opens bool, cfg aether.StreamConfig) Reopener {
	return Reopener{session: session, opens: opens, cfg: cfg}
}

// StreamID is the ID of the stream r establishes, for its holders' logs.
func (r *Reopener) StreamID() uint64 { return r.cfg.StreamID }

// Reopen returns the stream's next generation. It ends with an error when ctx ends,
// the session closes, or OpenStream answers anything but a refusal that clears:
// aether.ErrDuplicateStreamID while the session still holds the ID, and
// aether.ErrStreamCapExhausted and aether.ErrStreamCreditRefused while other streams
// hold the session's room. A Noise session holds the ID for its quiet time after both
// CLOSEs, and an ID this side reset until the peer acknowledges the RESET and for the
// quiet time after that (NoiseSession.reopenQuietLocked). A byte-stream session holds
// the ID while the old stream is registered, and an ID this side reset until the peer's
// acknowledgment and no longer: the byte stream carries that acknowledgment behind
// every frame of the old stream (TCPSession.resetAcknowledged).
func (r *Reopener) Reopen(ctx context.Context) (aether.Stream, error) {
	if !r.opens {
		return r.session.AcceptStreamByID(ctx, r.cfg.StreamID)
	}
	if time.Since(r.opened) > ReopenHealthy {
		r.wait = 0
	}
	for {
		if r.wait == 0 {
			r.wait = ReopenMin
		}
		timer := time.NewTimer(r.wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		r.wait = min(2*r.wait, ReopenMax)
		if r.session.IsClosed() {
			return nil, aether.ErrSessionClosed
		}
		st, err := r.session.OpenStream(ctx, r.cfg)
		if err == nil {
			r.opened = time.Now()
			return st, nil
		}
		if !errors.Is(err, aether.ErrDuplicateStreamID) &&
			!errors.Is(err, aether.ErrStreamCapExhausted) &&
			!errors.Is(err, aether.ErrStreamCreditRefused) {
			return nil, err
		}
	}
}

// AbandonedDrainWait bounds how long CloseAbandoned keeps reading a stream whose
// consumer has finished, which is about one round trip for a peer that closes in
// turn. A peer that keeps sending past it is reset. pkg/dispatch's nodeStream.Close
// bounds its own end frame by it too.
const AbandonedDrainWait = 5 * time.Second

// CloseAbandoned closes st for a consumer that will read nothing more from it: what
// Send queued still reaches the peer, ahead of the CLOSE. It then reads off what the
// peer has sent or still sends, in the background, and resets the stream at its end
// or at AbandonedDrainWait. A closed stream's unread messages otherwise hold the
// peer's connection credit until aether's idle sweep, and sixteen such streams stall
// its session; a Reset of a stream that has already left writes nothing and returns
// the credit its queue still holds. Its callers are pkg/dispatch's nodeStream.Close,
// node's meshMessageStream.Close and meshswarm.Transport's teardown, none of which
// reads the stream after it: this goroutine would take what such a read was waiting
// for.
func CloseAbandoned(st aether.Stream) error {
	err := st.Close()
	go func() {
		defer func() { _ = recover() }()
		ctx, cancel := context.WithTimeout(context.Background(), AbandonedDrainWait)
		defer cancel()
		for {
			if _, rerr := st.Receive(ctx); rerr != nil {
				break
			}
		}
		_ = st.Reset(aether.ResetCancel)
	}()
	return err
}
