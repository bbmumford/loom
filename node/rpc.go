/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package node

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ORBTR/aether"
	aethermetrics "github.com/ORBTR/aether/metrics"
	"github.com/ORBTR/aether/rpc/pb"
	"github.com/bbmumford/loom/internal/securityctx"
	"github.com/bbmumford/loom/node/handlers"
	"github.com/bbmumford/loom/pkg/dispatch"
	"github.com/bbmumford/loom/pkg/rpc/effect"
	rpcscope "github.com/bbmumford/loom/pkg/rpc/scope"
	"github.com/bbmumford/loom/pkg/trace"
	"github.com/bbmumford/loom/ports"
	"golang.org/x/sync/singleflight"
	"google.golang.org/protobuf/proto"
)

// RPCForwarder finds and sends RPCs to the correct handler node when
// the current node does not handle the requested method locally.
type RPCForwarder interface {
	Forward(ctx context.Context, req *pb.RPCRequest) (*pb.RPCResponse, error)
}

// LoadAdvisor provides load and grade information for routing decisions.
// Implemented by Runtime — RPCServer depends on the interface, not the concrete type.
type LoadAdvisor interface {
	LocalLoad() int32
	PeerDispatchHealth() float64
	BestGradeToHandler(handler string) Grade
}

// rpcMetrics tracks per-handler RPC statistics.
type rpcMetrics struct {
	mu       sync.RWMutex
	handlers map[string]*handlerStats
}

type handlerStats struct {
	totalCalls    int64
	totalErrors   int64
	totalForwards int64
	lastLatency   time.Duration
}

func newRPCMetrics() *rpcMetrics {
	return &rpcMetrics{handlers: make(map[string]*handlerStats)}
}

func (m *rpcMetrics) getOrCreate(handler string) *handlerStats {
	m.mu.RLock()
	s, ok := m.handlers[handler]
	m.mu.RUnlock()
	if ok {
		return s
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.handlers[handler]; ok {
		return s
	}
	s = &handlerStats{}
	m.handlers[handler] = s
	return s
}

func (m *rpcMetrics) RecordLocal(handler string, success bool, latency time.Duration) {
	s := m.getOrCreate(handler)
	atomic.AddInt64(&s.totalCalls, 1)
	if !success {
		atomic.AddInt64(&s.totalErrors, 1)
	}
	s.lastLatency = latency
}

func (m *rpcMetrics) RecordForward(handler string, latency time.Duration) {
	s := m.getOrCreate(handler)
	atomic.AddInt64(&s.totalForwards, 1)
	s.lastLatency = latency
}

func (m *rpcMetrics) RecordForwardFail(handler string, latency time.Duration) {
	s := m.getOrCreate(handler)
	atomic.AddInt64(&s.totalForwards, 1)
	atomic.AddInt64(&s.totalErrors, 1)
	s.lastLatency = latency
}

// Stats returns a snapshot of per-handler metrics for monitoring.
func (m *rpcMetrics) Stats() map[string]map[string]int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make(map[string]map[string]int64, len(m.handlers))
	for name, s := range m.handlers {
		result[name] = map[string]int64{
			"calls":    atomic.LoadInt64(&s.totalCalls),
			"errors":   atomic.LoadInt64(&s.totalErrors),
			"forwards": atomic.LoadInt64(&s.totalForwards),
		}
	}
	return result
}

// dispatchLatencyRegistry holds per-handler DurationHist samples for
// dispatch_handler_latency_ms. Wraps a sync.Map<string,*DurationHist> with
// a double-checked load so the hot path is a single sync.Map.Load on the
// common case (handler already registered) and only takes the LoadOrStore
// slow path on first sight of a handler name.
//
// Cardinality is bounded by the handler registry — each example.<domain>.<Op>-style
// FQN gets exactly one entry, and there is no per-call or per-partition key
// component, so the map size stays at O(handlers) regardless of traffic.
type dispatchLatencyRegistry struct {
	hists sync.Map // map[string]*aethermetrics.DurationHist
}

// Record appends a sample for the given handler FQN.
// success is currently unused (we surface a single histogram per handler);
// it's accepted to keep the call site self-documenting in case we later
// want to split success-vs-error percentiles.
func (r *dispatchLatencyRegistry) Record(handler string, d time.Duration, success bool) {
	_ = success
	h, ok := r.hists.Load(handler)
	if !ok {
		fresh := &aethermetrics.DurationHist{}
		actual, _ := r.hists.LoadOrStore(handler, fresh)
		h = actual
	}
	h.(*aethermetrics.DurationHist).Record(d)
}

// dispatchLatencySnapshot is a per-handler readout used when surfacing the
// top-N entries in MeshMetrics.
type dispatchLatencySnapshot struct {
	Handler string
	Count   int
	P50US   int64
	P99US   int64
}

// TopN returns up to n handler snapshots sorted by sample count, descending.
// "Most-recently-active" is approximated by sample count: the DurationHist
// ring keeps the last 256 samples, so a handler that has been quiet will
// have a small Count() while busy handlers saturate at 256. Stable enough
// for operator-facing top-N display without adding a per-record timestamp.
func (r *dispatchLatencyRegistry) TopN(n int) []dispatchLatencySnapshot {
	if n <= 0 {
		return nil
	}
	var all []dispatchLatencySnapshot
	r.hists.Range(func(k, v interface{}) bool {
		name, _ := k.(string)
		hist, _ := v.(*aethermetrics.DurationHist)
		if hist == nil {
			return true
		}
		c := hist.Count()
		if c == 0 {
			return true
		}
		p50, _, p99 := hist.PercentileSnapshot()
		all = append(all, dispatchLatencySnapshot{
			Handler: name,
			Count:   c,
			P50US:   p50,
			P99US:   p99,
		})
		return true
	})
	sort.Slice(all, func(i, j int) bool {
		return all[i].Count > all[j].Count
	})
	if len(all) > n {
		all = all[:n]
	}
	return all
}

// bidiLatencyRegistry holds per-(transport, scope) DurationHist samples for
// bidirpc_call_latency_ms — the full client-side BidiRPC.Call round-trip
// (marshal → send → wait → correlate). Pairs with
// dispatch_handler_latency_ms: that one measures the responder's pure
// handler execution; this one measures the wire + queue time on top, so
// the gap between the two surfaces network or scheduler stalls vs handler
// work.
//
// Tag key is "<transport>|<scope>": transport is Protocol.String() with
// websocket and tls folded into "ws" (plus "unknown" for an empty label),
// and scope is one of the 3 origin/region values described on
// BidiRPC.scope (plus "unknown"). Cardinality is bounded by the product of
// those two small label sets, so the map never grows unbounded regardless
// of peer count.
type bidiLatencyRegistry struct {
	hists sync.Map // map[string]*aethermetrics.DurationHist
}

// Record appends a sample for the given (transport, scope) pair. Empty
// strings on either label are tolerated — they fall into a single
// "unknown" bucket so test bidis or ad-hoc constructions without peer
// context don't poison the labelled histograms. Negative or zero
// durations are dropped by DurationHist itself.
func (r *bidiLatencyRegistry) Record(transport, scope string, d time.Duration) {
	if transport == "" {
		transport = "unknown"
	}
	if scope == "" {
		scope = "unknown"
	}
	key := transport + "|" + scope
	h, ok := r.hists.Load(key)
	if !ok {
		fresh := &aethermetrics.DurationHist{}
		actual, _ := r.hists.LoadOrStore(key, fresh)
		h = actual
	}
	h.(*aethermetrics.DurationHist).Record(d)
}

// bidiLatencySnapshot is a per-(transport, scope) readout used when
// surfacing bidirpc_call_latency_ms in MeshMetrics.
type bidiLatencySnapshot struct {
	Transport string
	Scope     string
	Count     int
	P50US     int64
	P99US     int64
}

// Snapshots returns one entry per active (transport, scope) bucket. Order
// is unspecified — callers that care about display order should sort by
// transport/scope themselves. Returns nil if no samples have been
// recorded yet. Excludes buckets with zero samples so a freshly-started
// node doesn't surface placeholder zeros.
func (r *bidiLatencyRegistry) Snapshots() []bidiLatencySnapshot {
	var all []bidiLatencySnapshot
	r.hists.Range(func(k, v interface{}) bool {
		key, _ := k.(string)
		hist, _ := v.(*aethermetrics.DurationHist)
		if hist == nil {
			return true
		}
		c := hist.Count()
		if c == 0 {
			return true
		}
		// Split "<transport>|<scope>" — invalid keys go to (unknown, unknown).
		transport, scope := "unknown", "unknown"
		for i := 0; i < len(key); i++ {
			if key[i] == '|' {
				transport = key[:i]
				scope = key[i+1:]
				break
			}
		}
		p50, _, p99 := hist.PercentileSnapshot()
		all = append(all, bidiLatencySnapshot{
			Transport: transport,
			Scope:     scope,
			Count:     c,
			P50US:     p50,
			P99US:     p99,
		})
		return true
	})
	return all
}

// Context keys for RPC request enrichment
type rpcContextKey string

const (
	rpcNodeIDKey  rpcContextKey = "rpc.nodeID"
	rpcRegionKey  rpcContextKey = "rpc.region"
	rpcServiceKey rpcContextKey = "rpc.service"
	rpcHopsKey    rpcContextKey = "rpc.hops"
	// rpcCallerNodeKey carries the mesh node ID of the peer whose session
	// delivered this request. Set by every session-scoped entry point
	// (ServeMeshStream, BidiRPC.serve, HandleSession) and read through
	// CallerNode: by the dedup cache key, and by a server's refusal recorder
	// keying a caller that proved no partition. Empty on any path with no peer
	// session.
	rpcCallerNodeKey rpcContextKey = "rpc.callerNode"
)

// RPCServer handles incoming RPC connections using binary TLV wire format.
// Dispatches through HandlerRegistry with intelligent load-aware forwarding.
type RPCServer struct {
	registry       *handlers.HandlerRegistry
	forwarder      RPCForwarder
	logger         *log.Logger
	startTime      time.Time
	metrics        *rpcMetrics
	loadAdvisor    LoadAdvisor
	localID        string
	region         string
	serviceName    string
	activeHandlers int32 // atomic — concurrent handler goroutines

	// sealedPrincipalBinds / unsealedRequests count how each request arrived:
	// with a sealed principal that bindAuthenticatedPrincipal bound, or without
	// one, in which case it carries no caller identity at all.
	//
	// A sender whose own principal mint failed is indistinguishable here from a
	// sender that never had one. A non-zero unsealed count on a deployment that
	// believes all its callers are sealed is that belief being wrong, and every
	// such request is being denied by the handlers that declare a scope. Read
	// via PrincipalPathStats.
	sealedPrincipalBinds int64          // atomic
	unsealedRequests     int64          // atomic
	responseCache        *ResponseCache // dedup cache for parallel probes

	// inflight coalesces concurrent local runs of one dedup key into one
	// (executeOnce).
	inflight singleflight.Group

	// authValidator stamps wire-envelope partition IDs onto the platform-
	// canonical context key (convention (b) in handleRequest). Injected
	// from Config.AuthValidator; defaults to the loom-local securityctx
	// implementation, which a composition root whose domain handlers read
	// identity through their own helpers package must override so those
	// handlers see the value.
	authValidator ports.AuthValidator

	// dispatchLatency records per-handler registry.Dispatch wall-clock
	// duration (dispatch_handler_latency_ms). Updated in executeLocal so it covers both the
	// non-bidi path (handleRequest → executeLocal) AND the bidi path
	// (handleIncomingRequest → server.handleRequest → executeLocal).
	dispatchLatency dispatchLatencyRegistry

	// bidiLatency records the full BidiRPC.Call client-side round-trip
	// (bidirpc_call_latency_ms), tagged by (transport, scope). Lives on RPCServer (not on
	// individual BidiRPC instances) so all of a node's bidi sessions
	// aggregate into a single histogram per tag — operator dashboards
	// see one p50/p99 per (transport, scope), not per peer. Updated
	// from BidiRPC.Call's defer.
	bidiLatency bidiLatencyRegistry

	// bidiPhase{Marshal,Send,Wait} decompose the bidiLatency aggregate into
	// the three contiguous wall-clock phases inside BidiRPC.Call:
	// marshal = pb.MarshalRequest + Type-prefix concat
	// send = stream.Send (wire write + scheduler enqueue + park)
	// wait = pending-channel select waiting on the response demux
	// Sum approximation: bidiLatency ≈ marshal + send + wait (modulo
	// the inflight gauge / pending-map mutex overhead, all sub-µs).
	// Decomposition lets operators attribute a 5ms p50 same-origin
	// bidirpc round-trip to one of: codec cost, transport stall, or
	// peer-side dispatch + reply delay. Tagged by the same (transport,
	// scope) labels as bidiLatency.
	bidiPhaseMarshal bidiLatencyRegistry
	bidiPhaseSend    bidiLatencyRegistry
	bidiPhaseWait    bidiLatencyRegistry

	// bidiTimeout records DeadlineExceeded exits separately from the
	// success-path bidiLatency histogram. Without this split, every
	// caller-side timeout (default callerRequestTTL = 30s) injects a
	// 30,000ms sample into the bidiLatency histogram, pinning p99 at
	// the exact deadline value and making the histogram unreadable for
	// real successful-call latency. Per-tag tag = (transport, scope).
	bidiTimeout bidiLatencyRegistry
}

// NewRPCServer creates a new RPC server backed by a HandlerRegistry.
func NewRPCServer(registry *handlers.HandlerRegistry) *RPCServer {
	return &RPCServer{
		registry:      registry,
		logger:        log.Default(),
		startTime:     time.Now(),
		metrics:       newRPCMetrics(),
		responseCache: NewResponseCache(10 * time.Second),
		authValidator: securityctx.Default(),
	}
}

// SetAuthValidator injects the platform auth validator (Config.AuthValidator).
// Must be called before serving; nil is ignored (keeps the fail-closed
// loom-local default).
func (s *RPCServer) SetAuthValidator(v ports.AuthValidator) {
	if v != nil {
		s.authValidator = v
	}
}

// SetForwarder configures mesh-routed RPC forwarding.
func (s *RPCServer) SetForwarder(f RPCForwarder) {
	s.forwarder = f
}

// SetLoadAdvisor configures load-aware routing.
func (s *RPCServer) SetLoadAdvisor(la LoadAdvisor) {
	s.loadAdvisor = la
}

// SetNodeInfo configures context enrichment fields.
func (s *RPCServer) SetNodeInfo(nodeID, region, serviceName string) {
	s.localID = nodeID
	s.region = region
	s.serviceName = serviceName
}

// Metrics returns the per-handler RPC metrics for monitoring APIs.
func (s *RPCServer) Metrics() *rpcMetrics {
	return s.metrics
}

// ActiveHandlers returns the number of concurrent handler goroutines.
func (s *RPCServer) ActiveHandlers() int32 {
	return atomic.LoadInt32(&s.activeHandlers)
}

// DedupStats returns response cache hit/miss counters for observability.
func (s *RPCServer) DedupStats() (hits, misses int64) {
	if s.responseCache != nil {
		return s.responseCache.Stats()
	}
	return 0, 0
}

// PrincipalPathStats returns how many requests arrived with a sealed principal
// and how many arrived without one. A rising unsealed count is the tell that
// callers are reaching this node without a principal, either because they
// never mint one or because their mint silently failed.
func (s *RPCServer) PrincipalPathStats() (sealed, unsealed int64) {
	return atomic.LoadInt64(&s.sealedPrincipalBinds), atomic.LoadInt64(&s.unsealedRequests)
}

// DispatchLatencyTopN returns up to n per-handler dispatch latency snapshots,
// sorted by sample count descending. Powers the
// dispatch_handler_latency_ms_p50/p99_<handler> keys in Runtime.MeshMetrics
// without surfacing a key per handler in a registry that may hold 100+
// entries. Returns nil if no samples have been recorded yet.
func (s *RPCServer) DispatchLatencyTopN(n int) []dispatchLatencySnapshot {
	return s.dispatchLatency.TopN(n)
}

// RecordBidiLatency appends a sample to the bidirpc_call_latency_ms
// histogram. Called from BidiRPC.Call's defer with the full round-trip
// duration. Exposed (vs an internal method) because BidiRPC is in the
// same package but the call sequence is one tight defer at the top of
// Call — keeping the registry access behind a named method makes the
// intent explicit at the instrumentation site.
func (s *RPCServer) RecordBidiLatency(transport, scope string, d time.Duration) {
	s.bidiLatency.Record(transport, scope, d)
}

// RecordBidiPhaseMarshal records the time inside BidiRPC.Call spent on
// pb.MarshalRequest + type-prefix concat. Decomposes the bidiLatency aggregate
// so the operator can distinguish "codec cost" from "wire/wait cost".
func (s *RPCServer) RecordBidiPhaseMarshal(transport, scope string, d time.Duration) {
	s.bidiPhaseMarshal.Record(transport, scope, d)
}

// RecordBidiPhaseSend records the time inside BidiRPC.Call spent on
// stream.Send (wire write + scheduler enqueue + park). Elevated p50
// here vs marshal/wait fingerprints transport-level backpressure.
func (s *RPCServer) RecordBidiPhaseSend(transport, scope string, d time.Duration) {
	s.bidiPhaseSend.Record(transport, scope, d)
}

// RecordBidiPhaseWait records the time inside BidiRPC.Call spent
// blocked on the pending-channel demux waiting for the correlated
// response. Elevated p50 here vs marshal/send fingerprints peer-side
// dispatch + reply delay (or a wedged stream).
func (s *RPCServer) RecordBidiPhaseWait(transport, scope string, d time.Duration) {
	s.bidiPhaseWait.Record(transport, scope, d)
}

// RecordBidiTimeout records a DeadlineExceeded exit from BidiRPC.Call.
// Split from RecordBidiLatency so the success-path histogram is not
// pinned at the 30s callerRequestTTL by timed-out calls. Surfaced as
// bidirpc_timeout_ms_<p50|p99|count>_<transport>_<scope>.
func (s *RPCServer) RecordBidiTimeout(transport, scope string, d time.Duration) {
	s.bidiTimeout.Record(transport, scope, d)
}

// BidiTimeoutSnapshots returns one entry per (transport, scope) bucket
// for the timeout histogram. Used by Runtime.MeshMetrics to surface the
// timeout series alongside bidiLatency.
func (s *RPCServer) BidiTimeoutSnapshots() []bidiLatencySnapshot {
	return s.bidiTimeout.Snapshots()
}

// BidiPhaseSnapshots returns one slice per phase (marshal, send, wait),
// each holding one entry per (transport, scope) bucket. Runtime.MeshMetrics
// surfaces them as bidirpc_<marshal|send|wait>_ms_<p50|p99|count>_<transport>_<scope>.
func (s *RPCServer) BidiPhaseSnapshots() (marshal, send, wait []bidiLatencySnapshot) {
	return s.bidiPhaseMarshal.Snapshots(), s.bidiPhaseSend.Snapshots(), s.bidiPhaseWait.Snapshots()
}

// BidiLatencySnapshots returns one entry per (transport, scope) bucket
// that has recorded samples. Powers the
// bidirpc_latency_ms_p50/p99_<transport>_<scope> keys in
// Runtime.MeshMetrics. Cardinality is naturally bounded (the normalised
// transport labels × the 3 scope values, see bidiLatencyRegistry) so no
// top-N truncation is needed. Returns
// nil if no samples have been recorded yet.
func (s *RPCServer) BidiLatencySnapshots() []bidiLatencySnapshot {
	return s.bidiLatency.Snapshots()
}

// RegisterRPC registers a handler via the HandlerRegistry.
func (s *RPCServer) RegisterRPC(h handlers.RPCHandler) error {
	return s.registry.RegisterRPC(h)
}

// shouldForwardWithContext makes the grade-aware load-based forwarding decision.
func (s *RPCServer) shouldForwardWithContext(req *pb.RPCRequest) bool {
	if s.loadAdvisor == nil {
		return false
	}
	active := atomic.LoadInt32(&s.activeHandlers)
	peerHealth := s.loadAdvisor.PeerDispatchHealth()

	if req.Hops >= pb.MaxRPCHops-1 {
		return false // prevent forwarding loops
	}
	if peerHealth < 0.3 {
		return false // peers mostly dead
	}
	if active > 50 {
		return true // local overloaded
	}
	bestGrade := s.loadAdvisor.BestGradeToHandler(req.Handler)
	if bestGrade >= GradeA && active > 20 {
		return true // Grade A path + moderate load
	}
	if bestGrade >= GradeB && active > 35 {
		return true // Grade B path + higher load
	}
	return false
}

// ServeSession handles an incoming VL1 session using binary TLV wire format.
// Wire format: pb.MarshalRequest() → session.Send() (matches rpc/client/client.go).
func (s *RPCServer) ServeSession(ctx context.Context, session aether.Connection) error {
	s.logger.Printf("[RPC] Serving session from %s", session.RemoteNodeID().Short())

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		req, err := s.readMessage(ctx, session)
		if err != nil {
			if err == io.EOF {
				s.logger.Printf("[RPC] Session closed by remote node %s", session.RemoteNodeID().Short())
				return nil
			}
			return fmt.Errorf("read message: %w", err)
		}

		// Dedup entries are scoped to the delivering peer.
		resp := s.handleRequest(withCallerNode(ctx, string(session.RemoteNodeID())), req)
		if err := s.writeMessage(ctx, session, resp); err != nil {
			return fmt.Errorf("write response: %w", err)
		}
	}
}

// withCallerNode stamps the peer node ID whose session delivered a request.
// Called by every session-scoped entry point; see rpcCallerNodeKey.
func withCallerNode(ctx context.Context, nodeID string) context.Context {
	if nodeID == "" {
		return ctx
	}
	return context.WithValue(ctx, rpcCallerNodeKey, nodeID)
}

// CallerNode returns the node ID of the peer whose session delivered the
// request ctx belongs to, or "" when it did not arrive over a peer session. A
// server's refusal recorder reads it at the check point to tell apart mesh
// callers that proved no partition, which carry nothing else to key on.
func CallerNode(ctx context.Context) string {
	if v, ok := ctx.Value(rpcCallerNodeKey).(string); ok {
		return v
	}
	return ""
}

// dedupCacheKey composes the response-cache key from every dimension a cached
// response must not cross: the caller (dedupCaller), the handler, the call's
// logical request id and the digest of its payload. requestDedupKey builds it
// for handleRequest, which looks it up before running or forwarding a request
// and coalesces concurrent arrivals of one key into one execution.
//
// 🔴 THE REQUEST ID ALONE IS NOT AN IDENTITY. It is a caller-supplied wire
// string in a process-global namespace, and an entry is written for every
// successful local execution with a 10s TTL. Keyed on it alone, any two
// requests sharing an id collide regardless of who sent them or what they
// called — one caller's `example.auth.Login` response answers another's
// `example.dhcp.ListLeases`, because the only thing compared is "42" == "42".
// The ids this module mints carry random bytes (newRequestID in
// pkg/dispatch/hwp_dispatch.go) and do not collide by chance, but the server
// reads whatever id a peer sends, so the key cannot rest on that. The payload
// digest keeps one id reused with a different body from reading the first
// body's answer.
//
// 🔑 LENGTH-PREFIXED, NOT DELIMITER-JOINED. requestID is fully caller-
// controlled, so any fixed separator is forgeable: with "a|b|c" a caller could
// send Id = "|example.auth.Login|42" and land on another handler's entry.
// Length prefixes make the encoding injective — one key can be produced by
// exactly one tuple — so no choice of requestID can impersonate a different
// (caller, handler, digest).
func dedupCacheKey(caller, handler, requestID, digest string) string {
	return lengthPrefixed(caller, handler, requestID, digest)
}

// lengthPrefixed joins parts so that one string comes from exactly one parts
// list: each part is written as its length, a colon, then the part.
func lengthPrefixed(parts ...string) string {
	var b strings.Builder
	for _, part := range parts {
		b.WriteString(strconv.Itoa(len(part)))
		b.WriteByte(':')
		b.WriteString(part)
	}
	return b.String()
}

// requestDedupKey is req's dedup key, or "" when req carries no request id and
// so cannot be joined with another attempt. The id is the logical one under
// dispatch.LogicalIDKey when present, because BidiRPC.Call replaces Id with its
// channel's wire id, and Id otherwise. handleRequest calls it only after any
// sealed principal on req was bound, so dedupCaller reads a principal this
// node admitted.
func requestDedupKey(ctx context.Context, req *pb.RPCRequest) string {
	logical := req.Context[dispatch.LogicalIDKey]
	if logical == "" {
		logical = req.Id
	}
	if logical == "" {
		return ""
	}
	digest := sha256.Sum256(req.Payload)
	return dedupCacheKey(dedupCaller(ctx, req), req.Handler, logical, hex.EncodeToString(digest[:]))
}

// dedupCaller is the caller dimension of a dedup key. A request carrying a
// sealed principal is keyed by that principal, encoded deterministically, and
// not by the peer that delivered it: a call relayed through another node and
// the same call sent direct arrive from different peers, and both must join
// one entry for the handler to run once. Two principals never share an entry.
// A request without one names no caller, so the delivering peer
// (CallerNode) is the only caller it has; requests that arrived over no
// peer session share one namespace with each other.
func dedupCaller(ctx context.Context, req *pb.RPCRequest) string {
	if req.Principal != nil {
		if b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req.Principal); err == nil {
			return lengthPrefixed("principal", string(b))
		}
	}
	return lengthPrefixed("peer", CallerNode(ctx))
}

// handleRequest processes a binary RPC request with intelligent dispatch.
// Dispatch chain: starting refusal → deadline and class refusal → timeout enforcement → context enrichment and principal bind → dedup → relay forward or load-aware local/forward decision → error.
func (s *RPCServer) handleRequest(ctx context.Context, req *pb.RPCRequest) *pb.RPCResponse {
	startTime := time.Now()

	// 0. Starting — while the registry is held until ready, every request,
	// one this node registers or not and a relay hop alike, is refused with
	// the typed starting refusal before anything else reads it, so nothing
	// runs and nothing is forwarded before the endpoint has installed its
	// policies and published. The refusal is stamped on the response so the
	// origin's HWPCaller reads a refusal that sent nothing and tries its next
	// route, and a bridge answers 503 with Retry-After.
	if s.registry != nil && !s.registry.Ready() {
		refusal := fmt.Errorf("%w: %s", dispatch.ErrStarting, req.Handler)
		resp := &pb.RPCResponse{
			Id:        req.Id,
			Success:   false,
			Error:     refusal.Error(),
			LatencyNs: int64(time.Since(startTime)),
		}
		dispatch.StampRefusal(resp, refusal)
		return resp
	}

	// 0a. Absolute deadline — a request that arrives past its deadline is
	// refused before it is executed or forwarded, with the typed refusal the
	// forwarder gives one it meets expired. The refusal is stamped on the
	// response because the Error text alone reaches the origin as a handler
	// rejection, which dispatch.HWPCaller cannot tell from the handler having
	// run and failed.
	if now := time.Now().UnixNano(); req.Deadline > 0 && now > req.Deadline {
		refusal := &RouteDeadlineError{Handler: req.Handler, Remaining: time.Duration(req.Deadline - now)}
		resp := &pb.RPCResponse{
			Id:        req.Id,
			Success:   false,
			Error:     refusal.Error(),
			LatencyNs: int64(time.Since(startTime)),
		}
		dispatch.StampRefusal(resp, refusal)
		return resp
	}

	// 0b. Operation class — a request naming a class the grade gate does not
	// declare is refused before it is executed or forwarded. The forwarder
	// refuses such a request too, but only on the forward path: without this
	// check the local path below would run it under no class at all, and the
	// load-based forward would turn the forwarder's refusal into a local run.
	if _, known := ParseOperationClass(req.Context["opClass"]); !known {
		refusal := &GradeTooLowError{Handler: req.Handler, Class: req.Context["opClass"], UnknownClass: true}
		resp := &pb.RPCResponse{
			Id:        req.Id,
			Success:   false,
			Error:     refusal.Error(),
			LatencyNs: int64(time.Since(startTime)),
		}
		dispatch.StampRefusal(resp, refusal)
		return resp
	}

	// 1. Timeout enforcement — use propagated deadline from caller.
	// req.TimeoutNs is nanoseconds (int64), set by AetherCaller's
	// buildRPCRequest from the caller's context deadline.
	if req.TimeoutNs > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.TimeoutNs))
		defer cancel()
	}

	// 2. Context enrichment — add local node info for handler use
	if s.localID != "" {
		ctx = context.WithValue(ctx, rpcNodeIDKey, s.localID)
		ctx = context.WithValue(ctx, rpcRegionKey, s.region)
		ctx = context.WithValue(ctx, rpcServiceKey, s.serviceName)
		ctx = context.WithValue(ctx, rpcHopsKey, int(req.Hops))
	}

	// 2b. Stamp the transport partition the session was accepted on, then bind
	// the optional typed caller principal. RPCRequest.Context is mutable
	// metadata and never establishes authority; only the transport the session
	// authenticated over, and a principal its admitter accepts, do. "" is a
	// session bound to no partition, and every other value is a partition.
	transportPartition := handlers.TransportPartitionFromContext(ctx)
	if transportPartition != "" {
		ctx = s.authValidator.WithPartitionID(ctx, transportPartition)
	}
	// Every error bindAuthenticatedPrincipal returns refuses the principal the
	// caller sent, so the failed response is stamped as a refusal of the
	// caller's authority (dispatch.StampDenial) with an error that wraps
	// scope.ErrDenied, which the binding's own errors and the consumer
	// admitter's do not: the Error text alone reaches dispatch.HWPCaller at the
	// origin as a handler failure, which the HTTP bridge proxying the call
	// answers 400 where it answers the far registry's refusal of the caller 403.
	typedPrincipal := false
	if req.Principal != nil {
		var err error
		ctx, err = s.bindAuthenticatedPrincipal(ctx, req, transportPartition)
		if err != nil {
			refused := &pb.RPCResponse{
				Id:        req.Id,
				Success:   false,
				Error:     fmt.Sprintf("authenticated principal denied: %v", err),
				LatencyNs: int64(time.Since(startTime)),
			}
			dispatch.StampDenial(refused, fmt.Errorf("%w: %w", rpcscope.ErrDenied, err))
			return refused
		}
		typedPrincipal = true
		atomic.AddInt64(&s.sealedPrincipalBinds, 1)
	}
	// Propagate the e2e trace ID from the wire envelope to ctx so this
	// node's handler logs, nested rpc.Call sites, and downstream-only
	// log helpers (trace.Tag) see the same ID the gateway started with.
	if req.TraceId != "" {
		ctx = trace.WithID(ctx, req.TraceId)
	}
	ctx = withClientAddress(ctx, req)
	ctx = withPayer(ctx, req)

	// A request without a sealed principal carries no caller identity: nothing
	// in req.Context but the client address and the payer (which authorise
	// nothing) is lifted into ctx, so every handler that declares a scope denies it. It is counted, because a sender whose own mint failed looks
	// exactly like this and the count is the only place that shows up.
	if !typedPrincipal {
		atomic.AddInt64(&s.unsealedRequests, 1)
	}

	// 3. Dedup — a request whose logical id, caller and payload match one this
	// node already answered with success, within the cache TTL, gets that
	// answer again instead of a second run. The lookup follows the principal
	// bind above, because the key's caller dimension is the bound principal
	// (requestDedupKey).
	dedupKey := requestDedupKey(ctx, req)
	if dedupKey != "" && s.responseCache != nil {
		if cached := s.responseCache.Get(dedupKey); cached != nil {
			cached.Id = req.Id
			return cached
		}
	}

	// 4. Intelligent dispatch: local vs forward decision
	var hasLocal bool
	if s.registry != nil {
		_, hasLocal = s.registry.GetMeta(req.Handler)
	}
	canForward := s.forwarder != nil && req.Hops < pb.MaxRPCHops

	// A request that names another node as its target reaches this node only
	// as a relay hop. A relay forwards; it never runs the handler, even one it
	// registers, because the caller chose the target and may have sent the
	// same call to it by another route.
	if req.TargetNodeId != "" && s.localID != "" && req.TargetNodeId != s.localID {
		if !canForward {
			return &pb.RPCResponse{
				Id:        req.Id,
				Success:   false,
				Error:     fmt.Sprintf("relay cannot forward %s to its target %s (hop %d)", req.Handler, req.TargetNodeId, req.Hops),
				LatencyNs: int64(time.Since(startTime)),
			}
		}
		return s.forwardOnward(ctx, req, startTime)
	}

	// If both paths available, check if we should forward instead of local
	//
	// The forwarded response is NOT cached in s.responseCache.
	// Intentional — when this node forwards, it's acting as a proxy hop;
	// the canonical responder is the node that actually executes the
	// handler. That node's own responseCache stores the successful
	// result. Caching the forwarded copy here would (a) double-cache
	// for the network and (b) tie the proxy's cache TTL to upstream
	// state it doesn't own.
	if hasLocal && canForward && s.shouldForwardWithContext(req) {
		req.Hops++
		resp, err := s.forwarder.Forward(ctx, req)
		if err == nil {
			s.metrics.RecordForward(req.Handler, time.Since(startTime))
			return resp
		}
		req.Hops-- // restore for local execution
		// Forwarding failed. This forward is load relief for a handler this
		// node serves, so a forward that never left (dispatch.Unsent: the
		// forwarder found no path, or refused every path for the class floor
		// or the remaining budget) leaves the request to run here: a local
		// run leaves on no route, so no route floor applies to it. The
		// request's class is a declared one by step 0b. A forward that left
		// and went unanswered may have run on the peer, so only a Repeatable
		// handler runs here after one.
		if !dispatch.Unsent(err) && !s.localEffect(req.Handler).Repeatable() {
			s.metrics.RecordForwardFail(req.Handler, time.Since(startTime))
			return forwardFailure(req, err, startTime, &dispatch.AmbiguousEffectError{Handler: req.Handler, Cause: err})
		}
	}

	// Execute locally if handler registered
	if hasLocal {
		return s.executeOnce(ctx, req, dedupKey, startTime)
	}

	// If this node was the intended target but doesn't have the handler,
	// fail immediately instead of re-forwarding (prevents routing loops).
	if req.TargetNodeId != "" && s.localID != "" && req.TargetNodeId == s.localID {
		return &pb.RPCResponse{
			Id:        req.Id,
			Success:   false,
			Error:     fmt.Sprintf("handler %s not found on target node", req.Handler),
			LatencyNs: int64(time.Since(startTime)),
		}
	}

	// Forward to a peer that handles it
	if canForward {
		return s.forwardOnward(ctx, req, startTime)
	}

	// No handler found anywhere
	return &pb.RPCResponse{
		Id:        req.Id,
		Success:   false,
		Error:     fmt.Sprintf("unknown handler: %s (hops: %d)", req.Handler, req.Hops),
		LatencyNs: int64(time.Since(startTime)),
	}
}

func (s *RPCServer) bindAuthenticatedPrincipal(
	ctx context.Context,
	req *pb.RPCRequest,
	transportPartition string,
) (context.Context, error) {
	wire := req.Principal
	if wire == nil {
		return ctx, nil
	}
	if transportPartition == "" {
		return ctx, fmt.Errorf("a mesh principal requires a partition-bound transport")
	}

	// Reconstruct the opaque identity generically from the wire axes — aether
	// named none — dropping any axis with an empty name or value (an absent axis
	// must stay absent, never a "" presence). The subject travels in Subject and
	// the partition in Partition.
	axes := make([]rpcscope.ScopeValue, 0, len(wire.Axes))
	for _, a := range wire.Axes {
		if a.GetName() == "" || a.GetValue() == "" {
			continue
		}
		axes = append(axes, rpcscope.ScopeValue{Name: a.GetName(), Value: a.GetValue()})
	}
	identity, err := rpcscope.NewCompleteIdentity(wire.Subject, axes...)
	if err != nil {
		return ctx, err
	}
	identity = identity.WithPartition(wire.GetPartitionId())
	principal, err := rpcscope.NewAuthenticatedPrincipal(identity, wire.Scopes)
	if err != nil {
		return ctx, err
	}

	// Every field above is the sending peer's assertion. The consumer's
	// admitter decides whether this transport may carry it; loom applies no
	// rule of its own. Without an admitter no mesh principal is accepted.
	admitter, ok := s.authValidator.(ports.PrincipalAdmitter)
	if !ok {
		return ctx, fmt.Errorf("a mesh principal requires a consumer principal admitter")
	}
	if err := admitter.AdmitPrincipal(ctx, transportPartition, principal); err != nil {
		return ctx, fmt.Errorf("principal not admitted over transport %q: %w", transportPartition, err)
	}

	ctx = rpcscope.WithAuthenticatedPrincipal(ctx, principal)
	if stamper, ok := s.authValidator.(ports.AuthenticatedPrincipalStamper); ok {
		ctx = stamper.WithAuthenticatedPrincipal(ctx, principal)
	}
	return ctx, nil
}

// executeLocal dispatches an RPC to the local HandlerRegistry with active handler tracking.
//
// The result is read by handlers.Outcome. A refusal of the caller's
// authority, an error Dispatch returns or the Denied of the response it gives,
// is stamped on the failed response (dispatch.StampDenial), and a handler's
// conflict with the state it holds, such an error or the response's Conflict,
// likewise (dispatch.StampConflict, which leaves a response StampDenial
// stamped): the Error text alone reaches dispatch.HWPCaller at the origin as a
// handler failure, which the HTTP bridge proxying the call would answer 400
// where it answers the same refusal in its own process 403, or the same
// conflict 409.
func (s *RPCServer) executeLocal(ctx context.Context, req *pb.RPCRequest, startTime time.Time) *pb.RPCResponse {
	atomic.AddInt32(&s.activeHandlers, 1)
	defer atomic.AddInt32(&s.activeHandlers, -1)

	handlerReq := &handlers.RPCRequest{
		ID:        req.Id,
		Handler:   req.Handler,
		Payload:   req.Payload,
		Timeout:   time.Duration(req.TimeoutNs),
		SessionID: req.SessionId,
		TraceID:   req.TraceId,
	}
	if req.Context != nil {
		handlerReq.Context = make(map[string]interface{})
		for k, v := range req.Context {
			handlerReq.Context[k] = v
		}
	}

	// dispatch_handler_latency_ms: time the pure handler logic
	// (validateScope + middleware Before + ExecuteRPC + middleware
	// After), excluding network decode/encode which happens in the
	// caller. This is the canonical instrumentation site for inbound
	// dispatch — both the non-bidi path (RPCServer.handleRequest) and
	// the bidi path (BidiRPC.handleIncomingRequest, which forwards
	// through server.handleRequest) terminate here.
	t0 := time.Now()
	resp, err := s.registry.Dispatch(ctx, handlerReq)
	// handlers.Outcome reads the result as the node's local dispatcher and
	// dispatch.LocalCaller read it, and never reads a response that is not
	// there: the raw ServeSession path runs this in a bare goroutine with no
	// recover, so a read of a missing response would stop the process.
	payload, failure := handlers.Outcome(resp, err)
	s.dispatchLatency.Record(req.Handler, time.Since(t0), failure == nil)
	if failure != nil {
		// The failure's words are the response's Error text when the handler
		// answered a failed response, and its kind, and a coded refusal's
		// status and code, are stamped for the origin's HWPCaller to read back
		// as the same refusal or conflict.
		latency := time.Since(startTime)
		if err == nil && resp != nil {
			latency = resp.Latency
		}
		failed := &pb.RPCResponse{
			Id:        req.Id,
			Success:   false,
			Error:     failure.Error(),
			LatencyNs: int64(latency),
		}
		dispatch.StampDenial(failed, failure)
		dispatch.StampConflict(failed, failure)
		dispatch.StampCoded(failed, failure)
		return failed
	}
	return &pb.RPCResponse{
		Id:        req.Id,
		Success:   true,
		Payload:   payload,
		Error:     resp.Error,
		LatencyNs: int64(resp.Latency),
	}
}

// forwardOnward sends req on through the forwarder, as a relay hop or for a
// handler this node does not register, and answers with the forwarded response
// or a failed one.
func (s *RPCServer) forwardOnward(ctx context.Context, req *pb.RPCRequest, startTime time.Time) *pb.RPCResponse {
	req.Hops++
	resp, err := s.forwarder.Forward(ctx, req)
	if err != nil {
		s.metrics.RecordForwardFail(req.Handler, time.Since(startTime))
		return forwardFailure(req, err, startTime, err)
	}
	s.metrics.RecordForward(req.Handler, time.Since(startTime))
	return resp
}

// forwardFailure is the failed response for a forward of req that ended with
// err. The Error text alone reaches the origin as a handler rejection, so stamp
// is stamped on it as well (dispatch.StampRefusal): a grade or deadline
// refusal, or an ambiguous outcome, reaches dispatch.HWPCaller there typed.
func forwardFailure(req *pb.RPCRequest, err error, startTime time.Time, stamp error) *pb.RPCResponse {
	failed := &pb.RPCResponse{
		Id:        req.Id,
		Success:   false,
		Error:     fmt.Sprintf("forward %s failed (hop %d): %v", req.Handler, req.Hops, err),
		LatencyNs: int64(time.Since(startTime)),
	}
	dispatch.StampRefusal(failed, stamp)
	return failed
}

// localEffect is the effect class this node's registry declares for handler,
// and effect.Unsafe when it declares none or does not register it.
func (s *RPCServer) localEffect(handler string) effect.Class {
	if s.registry == nil {
		return effect.Unsafe
	}
	meta, ok := s.registry.GetMeta(handler)
	if !ok {
		return effect.Unsafe
	}
	return handlers.EffectOf(meta)
}

// executeOnce runs req on this node's handler once per dedupKey: an arrival
// while the key's run is in flight waits for that run and receives a copy of
// its response, and a successful response is cached under the key for the
// cache TTL. Concurrent arrivals are the case the cache alone misses, because
// the cache holds an answer only after the first run returns, and the routes
// of one call can deliver it to this node at the same moment. A request with no
// dedupKey runs on its own.
func (s *RPCServer) executeOnce(ctx context.Context, req *pb.RPCRequest, dedupKey string, startTime time.Time) *pb.RPCResponse {
	run := func() *pb.RPCResponse {
		resp := s.executeLocal(ctx, req, startTime)
		s.metrics.RecordLocal(req.Handler, resp.Success, time.Since(startTime))
		// Cache only successful responses.
		// Caching failures (e.g., "handler not found" returned because
		// of a hot-reload race) poisons subsequent parallel-probe
		// lookups for 10 s — even when a different valid target
		// exists in the mesh. Treating failures as cacheable
		// effectively rate-limits recovery to the cache TTL.
		if dedupKey != "" && s.responseCache != nil && resp.Success {
			s.responseCache.Put(dedupKey, resp)
		}
		return resp
	}
	if dedupKey == "" {
		return run()
	}
	v, _, _ := s.inflight.Do(dedupKey, func() (any, error) {
		if s.responseCache != nil {
			if cached := s.responseCache.Get(dedupKey); cached != nil {
				return cached, nil
			}
		}
		return run(), nil
	})
	// Every waiter gets its own copy: callers write resp.Id for correlation
	// (BidiRPC.handleIncomingRequest), and the shared value is one pointer.
	resp := cloneRPCResponse(v.(*pb.RPCResponse))
	resp.Id = req.Id
	return resp
}

// readMessage reads a binary TLV message from the session.
func (s *RPCServer) readMessage(ctx context.Context, session aether.Connection) (*pb.RPCRequest, error) {
	body, err := session.Receive(ctx)
	if err != nil {
		return nil, err
	}

	req, err := pb.UnmarshalRequest(body)
	if err != nil {
		return nil, fmt.Errorf("unmarshal binary request: %w", err)
	}
	return req, nil
}

// writeMessage writes a binary TLV message to the session.
func (s *RPCServer) writeMessage(ctx context.Context, session aether.Connection, resp *pb.RPCResponse) error {
	body, err := pb.MarshalResponse(resp)
	if err != nil {
		return fmt.Errorf("marshal binary response: %w", err)
	}
	return session.Send(ctx, body)
}

// HandleIncomingSessions processes incoming VL1 sessions with RPC protocol on a
// listener bound to no partition: a session that names no partition itself is
// bound to none.
func (s *RPCServer) HandleIncomingSessions(ctx context.Context, listener aether.Listener) {
	s.HandleIncomingSessionsForPartition(ctx, listener, "")
}

// HandleIncomingSessionsForPartition processes incoming sessions, resolving the
// transport-level partition for each. fallbackPartitionID is used for a session
// that carries no embedded partition (a dedicated single-partition transport);
// on a shared preamble transport the partition is read from the session. An
// empty fallbackPartitionID binds such a session to no partition.
func (s *RPCServer) HandleIncomingSessionsForPartition(ctx context.Context, listener aether.Listener, fallbackPartitionID string) {
	s.logger.Printf("[RPC] Listening for incoming mesh connections (partition fallback: %s)...", fallbackPartitionID)

	for {
		select {
		case <-ctx.Done():
			s.logger.Println("[RPC] Incoming connection handler stopped")
			return
		default:
			session, err := listener.Accept(ctx)
			if err != nil {
				if err != context.Canceled && err != io.EOF {
					s.logger.Printf("[RPC] Accept error: %v", err)
				}
				return
			}

			partitionID := fallbackPartitionID
			if tas, ok := session.(aether.PartitionAwareSession); ok {
				if tid := tas.ScopeID(); tid != "" {
					partitionID = tid
				}
			}

			sessionCtx := handlers.WithTransportPartition(ctx, partitionID)

			// Spawn via safeGo so a panic anywhere inside ServeSession
			// (e.g. a handler reached via the non-bidi path, before
			// Stream 1 wires up) doesn't take down the entire node
			// process. The bidi recovery only protects the BidiRPC
			// path; this is the outer defence.
			func(sess aether.Connection, sCtx context.Context) {
				safeGo("rpc.ServeSession", func() {
					defer closeDiscarded(sess)

					s.logger.Printf("[RPC] Accepted connection from %s (partition: %s)",
						sess.RemoteNodeID().Short(), partitionID)

					if err := s.ServeSession(sCtx, sess); err != nil {
						if err != context.Canceled && err != io.EOF {
							s.logger.Printf("[RPC] Session error from %s: %v", sess.RemoteNodeID().Short(), err)
						}
					}

					s.logger.Printf("[RPC] Session closed from %s", sess.RemoteNodeID().Short())
				})
			}(session, sessionCtx)
		}
	}
}

// ---------------------------------------------------------------------------
// Built-in RPC Handlers (registered via HandlerRegistry)
// ---------------------------------------------------------------------------

// PingRPCHandler implements handlers.RPCHandler for ping requests.
// Echoes the payload back with a JSON response containing a timestamp.
type PingRPCHandler struct{}

func (h *PingRPCHandler) Name() string                { return "ping" }
func (h *PingRPCHandler) Role() string                { return "system" }
func (h *PingRPCHandler) RequiresAuth() bool          { return false }
func (h *PingRPCHandler) AllowedAuthTypes() []string  { return nil }
func (h *PingRPCHandler) Scopes() []string            { return nil }
func (h *PingRPCHandler) Scope() handlers.Scope       { return handlers.ScopeNone }
func (h *PingRPCHandler) AllowedPartitions() []string { return nil }

func (h *PingRPCHandler) ExecuteRPC(ctx context.Context, req *handlers.RPCRequest) (*handlers.RPCResponse, error) {
	type PingRequest struct {
		Message string `json:"message"`
	}
	type PingResponse struct {
		Message   string    `json:"message"`
		Timestamp time.Time `json:"timestamp"`
	}

	var pingReq PingRequest
	if len(req.Payload) > 0 {
		_ = json.Unmarshal(req.Payload, &pingReq)
	}

	resp := PingResponse{
		Message:   fmt.Sprintf("pong: %s", pingReq.Message),
		Timestamp: time.Now(),
	}

	payload, _ := json.Marshal(resp)
	return &handlers.RPCResponse{
		Success: true,
		Payload: payload,
	}, nil
}

// StatusRPCHandler returns node status information.
//
// `Status` is derived from three sources with three DIFFERENT roles, which are
// deliberately not averaged. A literal "healthy" would be infinitely confident
// and computed from nothing:
//
//	HealthEvaluator    AUTHORITATIVE for the headline — the per-service verdict a
//	                   remote caller acts on ("should I route work here").
//	SelfHealthMonitor  a META signal, not a peer of the other two. If observability
//	                   itself is stalled the other sources are UNRELIABLE, so it maps
//	                   to "unknown" — NEVER to "degraded", NEVER silently to "healthy".
//	obshealth.Registry DETAIL. Degraded subsystems belong in a detail field, not the
//	                   headline.
//
// 🔴 THE RULE THAT DECIDES EVERY CASE BELOW: never report a verdict more confident
// than the instrument that produced it. A node that cannot see itself must say so
// on the wire — reporting "healthy" from stalled observability is signed false
// evidence, and it is read at exactly the moment it matters, during an outage.
//
// rt may be nil (the pre-construction, and tests); everything degrades to
// "unknown" rather than panicking or inventing confidence.
type StatusRPCHandler struct {
	identity  *NodeIdentity
	startTime time.Time
	rt        *Runtime
}

// Status verdict values. "unknown" is a first-class answer here, not a failure.
const (
	statusUnknown = "unknown"

	// confidence reports how much the verdict is worth, so a caller never has to
	// infer instrument health from the verdict itself.
	confidenceAuthoritative = "authoritative" // observability healthy
	confidenceLagging       = "lagging"       // observability behind but reporting
	confidenceLow           = "low"           // observability stalled or absent
)

// statusVerdict computes the headline and its confidence from the three sources.
// Split out from ExecuteRPC so the precedence is testable without an RPC.
func (h *StatusRPCHandler) statusVerdict() (status, confidence string, obs ObservabilityHealth) {
	if h.rt == nil {
		return statusUnknown, confidenceLow, obs
	}

	// META FIRST: if observability is stalled, no verdict below it is trustworthy,
	// so we do not compute one. This ordering IS the rule — asking the evaluator
	// first and then downgrading would still let a stale verdict reach the wire.
	if sh := h.rt.SelfHealth(); sh != nil {
		obs = sh.Check()
		if obs.Status == "stalled" {
			return statusUnknown, confidenceLow, obs
		}
	}

	ev := h.rt.HealthEvaluator()
	if ev == nil {
		return statusUnknown, confidenceLow, obs
	}

	conf := confidenceAuthoritative
	if obs.Status == "lagging" {
		conf = confidenceLagging
	}
	return ev.MeshStatus(h.rt.Config().ServiceName), conf, obs
}

func (h *StatusRPCHandler) Name() string                { return "status" }
func (h *StatusRPCHandler) Role() string                { return "system" }
func (h *StatusRPCHandler) RequiresAuth() bool          { return false }
func (h *StatusRPCHandler) AllowedAuthTypes() []string  { return nil }
func (h *StatusRPCHandler) Scopes() []string            { return nil }
func (h *StatusRPCHandler) Scope() handlers.Scope       { return handlers.ScopeNone }
func (h *StatusRPCHandler) AllowedPartitions() []string { return nil }

func (h *StatusRPCHandler) ExecuteRPC(ctx context.Context, req *handlers.RPCRequest) (*handlers.RPCResponse, error) {
	// The four original fields keep their names and meanings; everything new is
	// ADDITIVE, which is what makes this wire-safe for any existing reader.
	type StatusResponse struct {
		NodeID    string    `json:"nodeId"`
		Uptime    string    `json:"uptime"`
		Timestamp time.Time `json:"timestamp"`
		Status    string    `json:"status"`

		// Confidence says how much Status is worth, so a caller never has to
		// infer instrument health from the verdict.
		Confidence string `json:"confidence"`
		// Observability is the META signal, reported beside the verdict rather
		// than folded into it.
		Observability string `json:"observability,omitempty"`
		// Subsystems is DETAIL: degraded subsystems never move the headline.
		DegradedSubsystems int `json:"degradedSubsystems"`
	}

	status, confidence, obs := h.statusVerdict()

	degraded := 0
	if h.rt != nil {
		if reg := h.rt.HealthRegistry(); reg != nil {
			degraded = reg.DegradedCount()
		}
	}

	resp := StatusResponse{
		NodeID:             h.identity.String(),
		Uptime:             time.Since(h.startTime).String(),
		Timestamp:          time.Now(),
		Status:             status,
		Confidence:         confidence,
		Observability:      obs.Status,
		DegradedSubsystems: degraded,
	}

	payload, _ := json.Marshal(resp)
	return &handlers.RPCResponse{
		Success: true,
		Payload: payload,
	}, nil
}
