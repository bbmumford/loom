/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package gossip

import (
	"context"
	"fmt"
	"io"
	"net"
	"time"

	sg "github.com/bbmumford/swarm/gossip"
)

// Engine drives the directory exchange over one stream: the initiator loop
// (Run) times G1 exchanges by AdaptiveInterval and carries PEX entries, RTT
// and backpressure signals; the responder loop (RunResponder) dispatches the
// G1, GB, G4 and G6 frames a peer sends to their handlers. The frame codecs
// live in swarm/gossip; the engine owns the choreography and the per-peer
// state (DeltaTracker watermarks, the reconcile and snapshot drivers).
//
// Consumers wire the Engine to their transport (for example an aether stream
// adapted to net.Conn).
type Engine struct {
	delta        *DeltaTracker
	pex          *sg.PEXManager
	adaptive     *AdaptiveInterval
	rtt          *NetworkRTTMeasurer
	backpressure *BackpressureMonitor
	reconcile    *ReconcileDriver
	snapshot     *SnapshotDriver

	stopped chan struct{}

	// ExchangeFunc is called by the engine to perform a single G1 exchange.
	// Consumers provide this: it encapsulates the record serialisation and
	// the send and receive over conn, and returns the exchange result the
	// adaptive interval is tuned by.
	ExchangeFunc func(ctx context.Context, conn net.Conn, meta *ExchangeMeta) (GossipResult, error)

	// resp holds the responder-loop configuration populated by
	// With*-option setters. RunResponder consults it at call time;
	// the zero value is usable (defaults apply) so initiator-only
	// consumers never set it.
	resp responderConfig

	// g1 holds the G1 exchange wiring (StateStore, codec, observer).
	// The native G1 handler installs itself only once WithG1Store and
	// WithG1Codec are both supplied.
	g1 g1Package
}

// EngineOption configures the engine at creation time.
type EngineOption func(*Engine)

// WithDelta enables delta sync with per-peer watermarks.
func WithDelta(dt *DeltaTracker) EngineOption {
	return func(e *Engine) { e.delta = dt }
}

// WithPEX enables peer exchange: Run piggybacks the manager's entries on
// each exchange and feeds the peer's entries back to it.
func WithPEX(pex *sg.PEXManager) EngineOption {
	return func(e *Engine) { e.pex = pex }
}

// PEXManager returns the PEX manager attached to this engine, or nil if PEX
// was not enabled.
func (e *Engine) PEXManager() *sg.PEXManager { return e.pex }

// WithAdaptive sets the adaptive interval tuner.
func WithAdaptive(a *AdaptiveInterval) EngineOption {
	return func(e *Engine) { e.adaptive = a }
}

// WithRTT enables RTT measurement.
func WithRTT(rtt *NetworkRTTMeasurer) EngineOption {
	return func(e *Engine) { e.rtt = rtt }
}

// WithBackpressure enables backpressure signaling.
func WithBackpressure(bp *BackpressureMonitor) EngineOption {
	return func(e *Engine) { e.backpressure = bp }
}

// WithReconcile wires a ReconcileDriver into the engine so the
// G4 frame handler dispatches inbound TableFrames into the driver's
// RunResponderRound. Without this option the engine's responder
// loop returns "unknown frame magic" on G4 frames.
func WithReconcile(d *ReconcileDriver) EngineOption {
	return func(e *Engine) { e.reconcile = d }
}

// WithSnapshot wires a SnapshotDriver into the engine so the G6
// frame handler dispatches inbound ManifestRequest / ShardRequest
// frames into the driver. Without this option G6 frames are unknown
// magic and a cold start converges by G1 full sync.
func WithSnapshot(d *SnapshotDriver) EngineOption {
	return func(e *Engine) { e.snapshot = d }
}

// WithExchangeFunc sets the wire-format-specific exchange function.
func WithExchangeFunc(fn func(ctx context.Context, conn net.Conn, meta *ExchangeMeta) (GossipResult, error)) EngineOption {
	return func(e *Engine) { e.ExchangeFunc = fn }
}

// NewEngine creates a gossip engine with the given options.
func NewEngine(opts ...EngineOption) *Engine {
	e := &Engine{
		stopped: make(chan struct{}),
	}
	for _, opt := range opts {
		opt(e)
	}
	// Apply defaults for components not explicitly set
	if e.delta == nil {
		e.delta = NewDeltaTracker()
	}
	if e.adaptive == nil {
		e.adaptive = NewAdaptiveInterval(10*time.Second, 2*time.Second, 60*time.Second)
	}
	if e.rtt == nil {
		e.rtt = NewNetworkRTTMeasurer(10)
	}
	if e.backpressure == nil {
		e.backpressure = NewBackpressureMonitor()
	}
	return e
}

// Run starts the gossip exchange loop on the given connection.
// Blocks until ctx is cancelled, the connection closes, or Stop is called.
// The ExchangeFunc must be set before calling Run.
func (e *Engine) Run(ctx context.Context, conn net.Conn, peerNodeID string, onExchange func(GossipResult)) error {
	if e.ExchangeFunc == nil {
		return fmt.Errorf("gossip: ExchangeFunc not set — call WithExchangeFunc")
	}

	interval := e.adaptive.Current()
	if interval <= 0 {
		interval = 10 * time.Second
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-e.stopped:
			return nil
		case <-time.After(interval):
		}

		// exchangeAt becomes the peer's watermark: ExchangeFunc selects the
		// records it sends after this point, so a record stored while the
		// exchange runs falls at or after the watermark and is in the next
		// Delta rather than in neither.
		exchangeAt := time.Now()

		// Each iteration runs in its own scope so `defer e.backpressure.Exit()`
		// fires at the end of the iteration instead of accumulating on the
		// goroutine's defer stack until Run returns. The previous shape
		// leaked ~96B per cycle and — worse — never decremented
		// pendingExchanges, so backpressure permanently tripped after
		// maxPending cycles. A fatal error bubbles out via the fatal flag.
		var (
			result    GossipResult
			fatal     error
			gotResult bool
		)
		func() {
			isOverloaded := e.backpressure.Enter()
			defer e.backpressure.Exit()

			meta := &ExchangeMeta{
				BackpressureSignal: isOverloaded,
			}
			if e.pex != nil {
				meta.PEXEntries = e.pex.BuildPEXEntries(peerNodeID)
			}

			res, err := e.ExchangeFunc(ctx, conn, meta)
			if err != nil {
				if isFatalError(err) {
					fatal = fmt.Errorf("gossip: exchange fatal: %w", err)
				}
				return
			}
			result = res
			gotResult = true
		}()
		if fatal != nil {
			return fatal
		}
		if !gotResult {
			continue
		}

		// Record RTT
		if result.NetworkRTT > 0 && e.rtt != nil {
			e.rtt.Record(result.NetworkRTT)
		}

		// Process PEX entries from peer
		if e.pex != nil && result.PeerMeta != nil && len(result.PeerMeta.PEXEntries) > 0 {
			e.pex.ProcessPEXEntries(result.PeerMeta.PEXEntries)
		}

		// Update delta tracker
		if e.delta != nil && peerNodeID != "" {
			e.delta.UpdateWatermark(peerNodeID, exchangeAt)
		}

		// Adapt interval based on result
		interval = e.adaptive.Next(result)

		// Notify callback
		if onExchange != nil {
			onExchange(result)
		}
	}
}

// Stop signals the engine to stop all exchange loops.
func (e *Engine) Stop() {
	select {
	case <-e.stopped:
	default:
		close(e.stopped)
	}
}

// Delta returns the delta tracker.
func (e *Engine) Delta() *DeltaTracker { return e.delta }

// Backpressure returns the backpressure monitor.
func (e *Engine) Backpressure() *BackpressureMonitor { return e.backpressure }

// RTT returns the RTT measurer.
func (e *Engine) RTT() *NetworkRTTMeasurer { return e.rtt }

// isFatalError returns true for errors that mean the connection is dead.
func isFatalError(err error) bool {
	if err == nil {
		return false
	}
	if err == io.EOF {
		return true
	}
	s := err.Error()
	return s == "EOF" ||
		s == "connection reset by peer" ||
		s == "broken pipe" ||
		s == "use of closed network connection" ||
		s == "session closed"
}
