/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package transport

import (
	"context"
	"fmt"
	"sync"

	task "github.com/bbmumford/loom/core/task"
	"github.com/bbmumford/loom/core/task/gateway"
)

// GatewayTransport bridges the gateway with a transport layer (gRPC, VL1, etc.).
type GatewayTransport interface {
	PublishOffer(ctx context.Context, offer task.TaskOffer) error
	PublishAssignment(ctx context.Context, assignment task.Assignment) error
	BidStream() <-chan task.Bid
	ResultStream() <-chan task.ResultReport
	ProgressStream() <-chan task.Progress
	Close() error
}

// ErrorHandler receives binding errors for observability.
type ErrorHandler func(error)

// BindingOption configures behaviour of BindGateway.
type BindingOption func(*bindingConfig)

type bindingConfig struct {
	errHandler ErrorHandler
}

// WithBindingErrorHandler registers a callback for errors surfaced by the binding.
func WithBindingErrorHandler(fn ErrorHandler) BindingOption {
	return func(cfg *bindingConfig) {
		cfg.errHandler = fn
	}
}

// GatewayBinding manages the lifecycle of a gateway <-> transport connection.
type GatewayBinding struct {
	cancel     context.CancelFunc
	transport  GatewayTransport
	errHandler ErrorHandler
	errCh      chan error
	wg         sync.WaitGroup
	once       sync.Once
}

// Errors exposes asynchronous errors encountered by the binding.
func (b *GatewayBinding) Errors() <-chan error { return b.errCh }

// Stop terminates the binding and closes the underlying aether.
func (b *GatewayBinding) Stop() {
	b.once.Do(func() {
		if b.cancel != nil {
			b.cancel()
		}
		if b.transport != nil {
			if err := b.transport.Close(); err != nil {
				b.reportError(fmt.Errorf("task: transport close: %w", err))
			}
		}
	})
}

// Wait blocks until all goroutines have completed and the error channel is closed.
func (b *GatewayBinding) Wait() { b.wg.Wait() }

// BindGateway connects a Gateway to a GatewayTransport, wiring outbound offers
// and assignments while feeding inbound bids, progress, and result reports.
func BindGateway(parent context.Context, gw *gateway.Gateway, transport GatewayTransport, opts ...BindingOption) *GatewayBinding {
	if gw == nil {
		panic("task: gateway is nil")
	}
	if transport == nil {
		panic("task: transport is nil")
	}

	cfg := bindingConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	ctx, cancel := context.WithCancel(parent)
	binding := &GatewayBinding{
		cancel:     cancel,
		transport:  transport,
		errHandler: cfg.errHandler,
		errCh:      make(chan error, 16),
	}

	start := func(fn func()) {
		binding.wg.Add(1)
		go func() {
			defer binding.wg.Done()
			fn()
		}()
	}

	start(func() { forwardOffers(ctx, gw, transport, binding.reportError) })
	start(func() { forwardAssignments(ctx, gw, transport, binding.reportError) })
	start(func() { forwardInboundBids(ctx, gw, transport, binding.reportError) })
	start(func() { forwardInboundResults(ctx, gw, transport, binding.reportError) })
	start(func() { forwardInboundProgress(ctx, gw, transport, binding.reportError) })

	go func() {
		<-ctx.Done()
		binding.Stop()
	}()

	go func() {
		binding.wg.Wait()
		binding.Stop()
		close(binding.errCh)
	}()

	return binding
}

func (b *GatewayBinding) reportError(err error) {
	if err == nil {
		return
	}
	if b.errHandler != nil {
		b.errHandler(err)
	}
	// errCh is closed when the binding stops; a send racing that close panics,
	// and recovering drops the report with the panic, so its value is unused.
	defer func() { _ = recover() }()
	select {
	case b.errCh <- err:
	default:
	}
}

func forwardOffers(ctx context.Context, gw *gateway.Gateway, transport GatewayTransport, report ErrorHandler) {
	for {
		select {
		case <-ctx.Done():
			return
		case offer, ok := <-gw.Offers():
			if !ok {
				return
			}
			err := transport.PublishOffer(ctx, offer)
			if err != nil {
				report(fmt.Errorf("task: publish offer: %w", err))
			}
			if dbgTaskTransport.Enabled() {
				dbgTaskTransport.Printf("offer for task %s published (error: %v)", offerTask(offer), err)
			}
		}
	}
}

func forwardAssignments(ctx context.Context, gw *gateway.Gateway, transport GatewayTransport, report ErrorHandler) {
	for {
		select {
		case <-ctx.Done():
			return
		case assignment, ok := <-gw.Assignments():
			if !ok {
				return
			}
			err := transport.PublishAssignment(ctx, assignment)
			if err != nil {
				report(fmt.Errorf("task: publish assignment: %w", err))
			}
			if dbgTaskTransport.Enabled() {
				dbgTaskTransport.Printf("assignment of task %s to %s published (error: %v)", assignment.TaskID, assignment.Primary, err)
			}
		}
	}
}

func forwardInboundBids(ctx context.Context, gw *gateway.Gateway, transport GatewayTransport, report ErrorHandler) {
	bids := transport.BidStream()
	if bids == nil {
		return
	}
	sink := gw.BidSink()
	for {
		select {
		case <-ctx.Done():
			return
		case bid, ok := <-bids:
			if !ok {
				return
			}
			select {
			case sink <- bid:
				if dbgTaskTransport.Enabled() {
					dbgTaskTransport.Printf("bid from %s for task %s handed to the gateway", bid.NodeID, bid.TaskID)
				}
			case <-ctx.Done():
				return
			}
		}
	}
}

func forwardInboundResults(ctx context.Context, gw *gateway.Gateway, transport GatewayTransport, report ErrorHandler) {
	results := transport.ResultStream()
	if results == nil {
		return
	}
	sink := gw.ResultSink()
	for {
		select {
		case <-ctx.Done():
			return
		case res, ok := <-results:
			if !ok {
				return
			}
			select {
			case sink <- res:
				if dbgTaskTransport.Enabled() {
					dbgTaskTransport.Printf("result of task %s from %s (%s) handed to the gateway", res.Result.TaskID, res.Result.NodeID, res.Result.Status)
				}
			case <-ctx.Done():
				return
			}
		}
	}
}

func forwardInboundProgress(ctx context.Context, gw *gateway.Gateway, transport GatewayTransport, report ErrorHandler) {
	progress := transport.ProgressStream()
	if progress == nil {
		return
	}
	sink := gw.ProgressSink()
	for {
		select {
		case <-ctx.Done():
			return
		case p, ok := <-progress:
			if !ok {
				return
			}
			select {
			case sink <- p:
				if dbgTaskTransport.Enabled() {
					dbgTaskTransport.Printf("progress of task %s from %s handed to the gateway", p.TaskID, p.NodeID)
				}
			case <-ctx.Done():
				return
			}
		}
	}
}

// offerTask is the ID of the task offer carries, or "" for an offer with none.
func offerTask(offer task.TaskOffer) string {
	if offer.Task == nil {
		return ""
	}
	return offer.Task.ID
}
