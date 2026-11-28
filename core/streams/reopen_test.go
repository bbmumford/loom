/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package streams

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ORBTR/aether"
)

// rpcConfig is a stream configuration the opener side opens with; Reopen reads only
// its ID and hands the rest to OpenStream.
var rpcConfig = aether.StreamConfig{StreamID: StreamRPC, Reliability: aether.ReliableOrdered}

// openedStream is what scriptedOpenSession's OpenStream returns once its refusals run
// out; Reopen only hands it back.
type openedStream struct{ aether.Stream }

// The reopener's error ends a reopen at once when the session has gone or OpenStream
// answers something that will not clear; a refusal that clears is opened through.
type scriptedOpenSession struct {
	aether.Session
	errs   []error
	opened atomic.Int32
}

func (s *scriptedOpenSession) IsClosed() bool { return false }
func (s *scriptedOpenSession) OpenStream(context.Context, aether.StreamConfig) (aether.Stream, error) {
	n := int(s.opened.Add(1)) - 1
	if n < len(s.errs) {
		return nil, s.errs[n]
	}
	return openedStream{}, nil
}

func TestReopenOpensThroughARefusalThatClears(t *testing.T) {
	s := &scriptedOpenSession{errs: []error{aether.ErrDuplicateStreamID, aether.ErrStreamCapExhausted, aether.ErrStreamCreditRefused}}
	r := NewReopener(s, true, rpcConfig)
	st, err := r.Reopen(context.Background())
	if err != nil || st == nil {
		t.Fatalf("reopen = %v, %v", st, err)
	}
	if got := s.opened.Load(); got != 4 {
		t.Fatalf("%d opens, want 4", got)
	}
	if r.wait <= ReopenMin {
		t.Fatalf("the wait stayed at %v across refusals", r.wait)
	}

	// A generation that lived past the healthy age starts the wait over; one
	// refused inside it keeps growing.
	grown := r.wait
	if _, err := r.Reopen(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r.wait <= grown {
		t.Fatalf("a reopen soon after the last left the wait at %v from %v", r.wait, grown)
	}
	r.opened = time.Now().Add(-ReopenHealthy - time.Second)
	r.wait = 16 * ReopenMin
	ctx, cancel := context.WithTimeout(context.Background(), 2*ReopenMin)
	defer cancel()
	if _, err := r.Reopen(ctx); err != nil {
		t.Fatalf("the reopen after a healthy generation waited past %v: %v", 2*ReopenMin, err)
	}
}

func TestReopenStopsOnARefusalThatWillNotClear(t *testing.T) {
	final := errors.New("wire versions refused")
	s := &scriptedOpenSession{errs: []error{final}}
	r := NewReopener(s, true, rpcConfig)
	if _, err := r.Reopen(context.Background()); !errors.Is(err, final) {
		t.Fatalf("err = %v", err)
	}
	if got := s.opened.Load(); got != 1 {
		t.Fatalf("%d opens", got)
	}
}
