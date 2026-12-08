/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package gossip

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	sg "github.com/bbmumford/swarm/gossip"
	"io"
	"net"
	"strings"
	"sync"
	"time"
)

// FrameAction is returned by a FrameHandler to drive the responder loop's
// next step. The handler has already consumed whatever body follows the
// frame magic; the action tells the loop whether to keep reading the
// next frame, exit cleanly (peer closed, no error), or exit with a
// failure (e.g. malformed frame that may leave the stream in an
// undefined state).
type FrameAction int

const (
	// FrameContinue keeps the responder loop running — read the next
	// frame magic.
	FrameContinue FrameAction = iota

	// FrameReturn exits the loop cleanly without error. Used when the
	// handler determines the peer-side has no more frames to send
	// (e.g. graceful goaway).
	FrameReturn

	// FrameFail exits the loop with an error — the stream is in an
	// unrecoverable state and the caller should tear down the
	// connection.
	FrameFail
)

// FrameHandler handles a single frame whose 2-byte magic has already
// been read by the responder loop. The handler reads the remaining
// bytes of the frame from conn, processes it, and returns a
// FrameAction to continue or exit.
//
// peerNodeID is the remote session's identity — threaded through from
// Engine.RunResponder so handlers can discriminate per-peer without a
// separate lookup.
type FrameHandler interface {
	Handle(ctx context.Context, conn net.Conn, peerNodeID string) FrameAction
}

// FrameHandlerFunc adapts a free function into a FrameHandler.
type FrameHandlerFunc func(ctx context.Context, conn net.Conn, peerNodeID string) FrameAction

// Handle delegates to the underlying function.
func (f FrameHandlerFunc) Handle(ctx context.Context, conn net.Conn, peerNodeID string) FrameAction {
	return f(ctx, conn, peerNodeID)
}

// responderConfig groups the tunables the responder loop consults.
// Populated from the engine's With* options at Run time.
type responderConfig struct {
	// handlers dispatches inbound frames by 2-byte magic. Contains
	// the built-in G1, GB, G4 and G6 handlers (installed by default) and
	// any consumer-supplied custom frame kinds registered via
	// RegisterFrameKind.
	handlers map[uint16]FrameHandler

	// firstFrameGrace is the window to wait after a fatal error
	// reading the very first frame — aether sessions routinely die
	// between stream-open and first-read (dedup race, grade reject)
	// and a single retry after a short delay distinguishes that from
	// a genuine fatal error. Zero disables the grace (return
	// immediately on first fatal).
	firstFrameGrace time.Duration

	// fatalClassifier reports whether an io error from the conn is
	// terminal (session gone) vs. transient (stream stall). Nil =
	// use the package default (EOF / reset / broken pipe).
	fatalClassifier func(error) bool

	// metaProvider builds the outbound ExchangeMeta at the start of
	// each G1 exchange so consumers can attach BackpressureSignal,
	// CacheFingerprint, or other per-tick metadata.
	metaProvider func() *ExchangeMeta

	// bufferPool returns a pooled []byte for inbound G1 payloads.
	// Default is the package's internal pool.
	bufferPool *sync.Pool

	// exchangeDeadline caps each G1 exchange's wall-clock time. Zero
	// disables the deadline.
	exchangeDeadline time.Duration

	// maxPayloadSize rejects inbound frames declaring a length above
	// this threshold — prevents a malformed or malicious peer from
	// forcing unbounded allocations.
	maxPayloadSize uint32

	// bucketFingerprintProvider, when set, lets the GB handler answer a
	// peer's bucket digest. Nil leaves GB unregistered. Auto-wired from the StateStore when it satisfies BucketDigest.
	bucketFingerprintProvider sg.BucketFingerprintProvider

	// digestBucketMin and digestBucketMax are the bucket counts the GB
	// handler answers, from WithDigestBucketBounds; digestBucketBounds reads
	// them. Zero leaves each at the range the one-byte count field carries.
	digestBucketMin, digestBucketMax uint16

	// bucketRecords, when set, lets the G1 handler serve only the records in a
	// peer's diverging buckets after a GB mismatch. Auto-wired from the
	// StateStore when it satisfies BucketRecordsProvider.
	bucketRecords sg.BucketRecordsProvider

	// divergingBuckets holds, per peer NodeID, the diverging-bucket set the GB
	// handler computed for the next G1 follow-up. Consumed (and cleared)
	// one-shot by selectOutboundRecords. sync.Map keeps the gossip read path
	// lock-free; values are divergingSet.
	divergingBuckets sync.Map

	// eventBus feeds SubscribeEvents listeners.
	eventBus *eventBus

	// seenIDTracking, when true, causes the default G1 handler to
	// populate GossipResult.SeenNodeIDs from applied records for
	// downstream liveness tracking.
	seenIDTracking bool
}

// eventBus is a simple fan-out to subscriber channels. Non-blocking:
// subscribers that aren't draining their channel miss events — no
// backpressure on the gossip hot path.
type eventBus struct {
	mu   sync.RWMutex
	subs []chan<- GossipEvent
}

func (b *eventBus) subscribe(ch chan<- GossipEvent) {
	b.mu.Lock()
	b.subs = append(b.subs, ch)
	b.mu.Unlock()
}

func (b *eventBus) emit(ev GossipEvent) {
	b.mu.RLock()
	subs := b.subs
	b.mu.RUnlock()
	for _, ch := range subs {
		select {
		case ch <- ev:
		default:
		}
	}
}

// WithFirstFrameGrace sets the grace period for the very first inbound
// frame on a responder connection. See responderConfig.firstFrameGrace.
func WithFirstFrameGrace(d time.Duration) EngineOption {
	return func(e *Engine) { e.resp.firstFrameGrace = d }
}

// WithFatalErrorClassifier replaces the default terminal-error check.
// The classifier returns true when the error means "session gone,
// exit loop" and false when "transient, keep trying."
func WithFatalErrorClassifier(fn func(error) bool) EngineOption {
	return func(e *Engine) { e.resp.fatalClassifier = fn }
}

// WithMetaProvider supplies the outbound ExchangeMeta builder for
// G1 handlers. Called once per exchange tick; nil = send an empty meta.
func WithMetaProvider(fn func() *ExchangeMeta) EngineOption {
	return func(e *Engine) { e.resp.metaProvider = fn }
}

// WithBufferPool shares a single buffer pool across gossip inbound
// reads. Useful when the consumer already owns a pool tuned for its
// typical payload size distribution.
func WithBufferPool(p *sync.Pool) EngineOption {
	return func(e *Engine) { e.resp.bufferPool = p }
}

// WithExchangeDeadline caps each G1 exchange at the given duration.
func WithExchangeDeadline(d time.Duration) EngineOption {
	return func(e *Engine) { e.resp.exchangeDeadline = d }
}

// WithMaxPayloadSize rejects inbound frames declaring a length above
// the threshold. Prevents malicious or malformed peers from forcing
// unbounded allocations.
func WithMaxPayloadSize(n uint32) EngineOption {
	return func(e *Engine) { e.resp.maxPayloadSize = n }
}

// WithBucketFingerprintProvider wires the bucket-digest source the GB handler
// answers from. Optional; auto-wired from the StateStore when it satisfies
// BucketDigest.
func WithBucketFingerprintProvider(bp sg.BucketFingerprintProvider) EngineOption {
	return func(e *Engine) { e.resp.bucketFingerprintProvider = bp }
}

// WithDigestBucketBounds sets the bucket counts the GB handler answers: a
// request of n buckets with min <= n <= max is digested at n, and any other is
// refused before its body is read (ReadBucketDigestBodyIn), failing the frame
// with no reply. The caller passes the bounds of the reconciliation profile its
// session negotiated; loom's gossip responder passes its gossip.reconcile
// profile's. A zero min reads as 1 and a zero max, or one above 256, as 256,
// the range the one-byte count field carries; a min above max refuses every
// request.
func WithDigestBucketBounds(min, max uint16) EngineOption {
	return func(e *Engine) { e.resp.digestBucketMin, e.resp.digestBucketMax = min, max }
}

// WithBucketRecordsProvider wires the bucket-scoped record source so the G1
// follow-up to a GB mismatch serves only the diverging buckets. Optional;
// auto-wired from the StateStore when it satisfies BucketRecordsProvider.
func WithBucketRecordsProvider(br sg.BucketRecordsProvider) EngineOption {
	return func(e *Engine) { e.resp.bucketRecords = br }
}

// WithSeenIDTracking enables/disables NodeID collection on G1
// applies (for liveness tracking).
func WithSeenIDTracking(enabled bool) EngineOption {
	return func(e *Engine) { e.resp.seenIDTracking = enabled }
}

// RegisterFrameKind installs a custom FrameHandler for a specific
// 2-byte magic. Returns an error if:
//   - the magic is DigestBucketMagic, ReconcileMagic or SnapshotMagic
//     (built-ins the engine wires from its With* options);
//   - the magic is already registered (double-register is almost
//     always a consumer wiring bug);
//   - handler is nil.
//
// GossipMagic (G1) is allowed: a consumer that supplies no G1 store and
// codec registers its own G1 handler.
//
// Call before RunResponder — concurrent registration during
// responder loop execution is a race.
func (e *Engine) RegisterFrameKind(magic uint16, handler FrameHandler) error {
	if handler == nil {
		return errors.New("gossip: nil FrameHandler")
	}
	if magic == sg.DigestBucketMagic || magic == sg.ReconcileMagic || magic == sg.SnapshotMagic {
		return fmt.Errorf("gossip: frame magic 0x%04X is a built-in; configure via With* options instead of overriding", magic)
	}
	if e.resp.handlers == nil {
		e.resp.handlers = make(map[uint16]FrameHandler)
	}
	if _, exists := e.resp.handlers[magic]; exists {
		return fmt.Errorf("gossip: frame magic 0x%04X already registered", magic)
	}
	e.resp.handlers[magic] = handler
	return nil
}

// EventBus returns the engine's event bus, lazily creating it.
// Used by sibling components (the reconcile and snapshot drivers)
// that emit events outside the responder loop.
func (e *Engine) EventBus() *eventBus {
	if e.resp.eventBus == nil {
		e.resp.eventBus = &eventBus{}
	}
	return e.resp.eventBus
}

// SubscribeEvents registers a non-blocking subscriber for gossip
// events. Unbuffered or slow channels drop events. Safe for
// concurrent use.
func (e *Engine) SubscribeEvents(ch chan<- GossipEvent) {
	if e.resp.eventBus == nil {
		e.resp.eventBus = &eventBus{}
	}
	e.resp.eventBus.subscribe(ch)
}

// RunResponder runs the responder-side loop on conn: read a 2-byte
// magic, dispatch to the registered FrameHandler, repeat until the
// context cancels or a handler returns FrameReturn/FrameFail.
//
// Unlike Run (which is timer-driven and initiator-only), RunResponder
// is purely reactive — it blocks reading frames until the peer sends
// one. Consumers typically run ONE side as initiator (via Run) and
// the OTHER side as responder (via RunResponder) over the same
// transport; some protocols (library LAD gossip) run responder on
// both sides and accept either-side initiation.
//
// The built-in G1, GB, G4 and G6 handlers are installed on first call so the
// standard gossip protocol works without custom RegisterFrameKind
// calls. Consumers that want to extend the protocol register before
// calling RunResponder.
func (e *Engine) RunResponder(ctx context.Context, conn net.Conn, peerNodeID string) error {
	e.resp.ensureDefaults(e)

	firstRead := true
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		var magicBuf [2]byte
		if _, err := io.ReadFull(conn, magicBuf[:]); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if e.resp.classifyFatal(err) {
				if firstRead && e.resp.firstFrameGrace > 0 {
					// Session died before the first frame. Give it a
					// grace window then retry once; exit silently on
					// repeat failure so the peer's retrying initiator
					// doesn't find itself spamming a dead responder
					// that logs every restart.
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(e.resp.firstFrameGrace):
					}
					if _, err2 := io.ReadFull(conn, magicBuf[:]); err2 != nil {
						return nil
					}
					firstRead = false
				} else {
					return err
				}
			} else {
				// Transient — emit event and loop to retry.
				e.resp.emit(EventFrameError, peerNodeID)
				continue
			}
		} else {
			firstRead = false
		}

		magic := binary.BigEndian.Uint16(magicBuf[:])
		handler, ok := e.resp.handlers[magic]
		if !ok {
			// Unknown magic — stream may be desynchronised.
			return fmt.Errorf("gossip: unknown frame magic 0x%04X", magic)
		}
		switch handler.Handle(ctx, conn, peerNodeID) {
		case FrameContinue:
			continue
		case FrameReturn:
			return nil
		case FrameFail:
			return errors.New("gossip: frame handler failed")
		}
	}
}

// ensureDefaults installs the built-in G1, GB, G4 and G6 handlers the
// first time the responder loop runs on this engine. Idempotent.
func (c *responderConfig) ensureDefaults(e *Engine) {
	if c.handlers == nil {
		c.handlers = make(map[uint16]FrameHandler)
	}
	// G1 native handler: installs itself only when both a StateStore and
	// a G1Codec are wired, so a consumer that registers its own G1
	// FrameHandler via RegisterFrameKind keeps control. The DeltaTracker
	// and metaProvider are optional; missing either degrades to full
	// snapshots or empty meta.
	if _, ok := c.handlers[sg.GossipMagic]; !ok && e.g1.store != nil && e.g1.codec != nil {
		if e.g1.delta == nil {
			e.g1.delta = e.delta
		}
		if e.g1.metaHook == nil {
			e.g1.metaHook = c.metaProvider
		}
		// The bucket digest source: auto-wired when the store can produce
		// one (a type assertion, since StateStore does not require it).
		if c.bucketFingerprintProvider == nil {
			if bp, ok := e.g1.store.(sg.BucketFingerprintProvider); ok {
				c.bucketFingerprintProvider = bp
			}
		}
		// And the bucket-scoped record source, so the G1 follow-up to a GB
		// mismatch can serve only the diverging buckets.
		if c.bucketRecords == nil {
			if br, ok := e.g1.store.(sg.BucketRecordsProvider); ok {
				c.bucketRecords = br
			}
		}
		c.handlers[sg.GossipMagic] = &g1Handler{cfg: c, g1: &e.g1}
	}
	// GB bucket-digest handler: registered whenever a bucket-fingerprint
	// source exists (explicitly wired or auto-wired from the store above).
	// Without one, GB frames are unknown magic and peers full-sync by G1.
	if _, ok := c.handlers[sg.DigestBucketMagic]; !ok && c.bucketFingerprintProvider != nil {
		c.handlers[sg.DigestBucketMagic] = &bucketDigestHandler{cfg: c}
	}
	// G4 reconciliation handler: dispatches TableFrame body bytes into the
	// consumer's ReconcileDriver. Wired only when a driver is supplied via
	// WithReconcile; otherwise G4 frames are unknown magic and the loop
	// exits cleanly so peers converge by G1 and the DeltaTracker.
	if _, ok := c.handlers[sg.ReconcileMagic]; !ok && e.reconcile != nil {
		c.handlers[sg.ReconcileMagic] = &reconcileHandler{cfg: c, driver: e.reconcile}
	}
	// G6 snapshot handler: same conditional wiring as G4.
	if _, ok := c.handlers[sg.SnapshotMagic]; !ok && e.snapshot != nil {
		c.handlers[sg.SnapshotMagic] = &snapshotHandler{cfg: c, driver: e.snapshot}
	}
	if c.fatalClassifier == nil {
		c.fatalClassifier = defaultFatalClassifier
	}
}

// classifyFatal invokes the configured classifier or the default.
func (c *responderConfig) classifyFatal(err error) bool {
	if c.fatalClassifier != nil {
		return c.fatalClassifier(err)
	}
	return defaultFatalClassifier(err)
}

// emit non-blocking publishes an event through the engine's event bus.
func (c *responderConfig) emit(kind GossipEventKind, peerNodeID string) {
	if c.eventBus == nil {
		return
	}
	c.eventBus.emit(GossipEvent{Kind: kind, PeerNodeID: peerNodeID, Time: time.Now()})
}

// emitErr publishes an event carrying the error that caused it.
func (c *responderConfig) emitErr(kind GossipEventKind, peerNodeID string, err error) {
	if c.eventBus == nil {
		return
	}
	c.eventBus.emit(GossipEvent{Kind: kind, PeerNodeID: peerNodeID, Err: err.Error(), Time: time.Now()})
}

// emitRecords publishes an event carrying a record count (e.g. the number of
// diverging buckets for EventDigestBucketMismatch).
func (c *responderConfig) emitRecords(kind GossipEventKind, peerNodeID string, records int) {
	if c.eventBus == nil {
		return
	}
	c.eventBus.emit(GossipEvent{Kind: kind, PeerNodeID: peerNodeID, Records: records, Time: time.Now()})
}

// maxDigestBuckets is the largest bucket count a GB frame carries: its count
// field is one byte, with 0 standing for 256.
const maxDigestBuckets = 256

// digestBucketBounds returns the bucket counts the GB handler answers, from
// WithDigestBucketBounds with its zero and over-range values read as the
// count field's own range [1, maxDigestBuckets].
func (c *responderConfig) digestBucketBounds() (int, int) {
	lo, hi := int(c.digestBucketMin), int(c.digestBucketMax)
	if lo < 1 {
		lo = 1
	}
	if hi == 0 || hi > maxDigestBuckets {
		hi = maxDigestBuckets
	}
	return lo, hi
}

// divergingSet is the per-peer bucket-scoping the GB handler stashes for the
// next G1 follow-up: serve only the records in `want` over `n` buckets.
type divergingSet struct {
	n    uint16
	want []bool
}

// setDivergingBuckets records the buckets that diverged with a peer so the next
// G1 reply to that peer is bucket-scoped. Overwrites any prior unconsumed set.
func (c *responderConfig) setDivergingBuckets(peerNodeID string, n uint16, want []bool) {
	if peerNodeID == "" || n == 0 || len(want) == 0 {
		return
	}
	c.divergingBuckets.Store(peerNodeID, divergingSet{n: n, want: want})
}

// takeDivergingBuckets returns and CLEARS a peer's diverging-bucket set — the
// bucket-scoped reply is a one-shot; the peer reverts to full snapshot/delta on
// the next exchange unless another mismatch re-arms it.
func (c *responderConfig) takeDivergingBuckets(peerNodeID string) (uint16, []bool, bool) {
	v, ok := c.divergingBuckets.LoadAndDelete(peerNodeID)
	if !ok {
		return 0, nil, false
	}
	ds := v.(divergingSet)
	return ds.n, ds.want, true
}

// defaultFatalClassifier marks EOF/connection-reset/broken-pipe as
// terminal. Any other error is treated as transient.
func defaultFatalClassifier(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	s := err.Error()
	return strings.Contains(s, "EOF") ||
		strings.Contains(s, "connection reset") ||
		strings.Contains(s, "broken pipe") ||
		strings.Contains(s, "use of closed")
}

// bucketDigestHandler is the built-in GB handler. It reads the peer's bucket-digest vector, replies with
// its own bucket vector at the same N, computes the diverging buckets, and
// stashes them so the next G1 reply to this peer is bucket-scoped. Requires a
// BucketFingerprintProvider; without one the magic is simply unregistered and
// peers fall back to full G1.
type bucketDigestHandler struct {
	cfg *responderConfig
}

// Handle implements FrameHandler. A request whose count lies outside
// digestBucketBounds fails the frame: its body is left unread, so the stream
// cannot be read further, and no digest is computed or written.
func (h *bucketDigestHandler) Handle(_ context.Context, conn net.Conn, peerNodeID string) FrameAction {
	lo, hi := h.cfg.digestBucketBounds()
	peerBuckets, _, err := sg.ReadBucketDigestBodyIn(conn, lo, hi)
	if err != nil {
		if errors.Is(err, sg.ErrDigestBucketCount) {
			h.cfg.emitErr(EventFrameError, peerNodeID, err)
			return FrameFail
		}
		if h.cfg.classifyFatal(err) {
			return FrameFail
		}
		h.cfg.emit(EventFrameError, peerNodeID)
		return FrameContinue
	}
	if h.cfg.bucketFingerprintProvider == nil {
		// Can't answer a bucket digest: nothing to compare against, so the
		// peer's next G1 full-syncs.
		return FrameContinue
	}
	// Match the peer's bucket count so the vectors are comparable index-for-index.
	n := uint16(len(peerBuckets)) //nolint:gosec // bounded by maxDigestBuckets in ReadBucketDigestBodyIn
	local := h.cfg.bucketFingerprintProvider.BucketDigest(n)

	// Reply with our own vector so the peer can localise its side of the
	// divergence too. Best-effort: a write failure just means this side won't
	// serve bucket-scoped, the peer falls back to full G1.
	if err := sg.WriteBucketDigest(conn, local, 0); err != nil {
		if h.cfg.classifyFatal(err) {
			return FrameFail
		}
		return FrameContinue
	}

	want := make([]bool, n)
	diverging := 0
	for i := 0; i < int(n) && i < len(local) && i < len(peerBuckets); i++ {
		if local[i] != peerBuckets[i] {
			want[i] = true
			diverging++
		}
	}
	if diverging > 0 {
		h.cfg.setDivergingBuckets(peerNodeID, n, want)
		h.cfg.emitRecords(EventDigestBucketMismatch, peerNodeID, diverging)
	}
	return FrameContinue
}
