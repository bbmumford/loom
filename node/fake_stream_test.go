/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"context"
	"net"
	"sync"

	aether "github.com/ORBTR/aether"
	"github.com/bbmumford/loom/meshswarm"
)

// fakeStream is an aether.Stream whose Receive is driven by the test: it
// yields whatever is pushed onto frames, and returns on ctx cancellation.
type fakeStream struct {
	id     uint64
	frames chan []byte

	mu     sync.Mutex
	closed bool
}

func newFakeStream(id uint64) *fakeStream {
	return &fakeStream{id: id, frames: make(chan []byte, 8)}
}

func (s *fakeStream) StreamID() uint64 { return s.id }

func (s *fakeStream) Send(ctx context.Context, data []byte) error { return nil }

func (s *fakeStream) Receive(ctx context.Context) ([]byte, error) {
	select {
	case f := <-s.frames:
		return f, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *fakeStream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *fakeStream) Reset(aether.ResetReason) error       { return nil }
func (s *fakeStream) SetPriority(weight uint8, dep uint64) {}
func (s *fakeStream) Config() aether.StreamConfig          { return meshswarm.StreamConfig() }
func (s *fakeStream) IsOpen() bool                         { return true }
func (s *fakeStream) Conn() net.Conn                       { return nil }
