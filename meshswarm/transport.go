/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

// Package meshswarm carries the swarm protocol over aether sessions. Transport
// implements swarm.Transport with one reliable-ordered stream per peer
// (streams.StreamSwarm), opened by the lower NodeID and claimed by the higher, and
// reopened on its live session after a typed reset. loom's node runtime attaches
// each session from its session hooks; any host holding aether sessions to its
// swarm peers attaches them with RegisterPeer and detaches them with UnregisterPeer.
package meshswarm

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/ORBTR/aether"
	"github.com/bbmumford/loom/core/streams"
	"github.com/bbmumford/swarm"
)

// sendTimeout bounds one frame's Send. A session's Send waits for room when
// its peer or transport has stalled, and the swarm engine fans out with repeated
// Send, so one stalled peer would hold every other peer's frame for as long as the
// session's own limit. A frame given up on here is repaired by the engine's
// anti-entropy, which reads the returned error as an undelivered frame.
const sendTimeout = 5 * time.Second

// ErrPeerNotRegistered is returned by Send when the destination peer has no
// swarm stream on this transport — it was never attached, or was unregistered.
//
// A nil there would report a send for a frame that never reached the wire: a
// caller told it succeeded cannot retry, and the swarm layer's anti-entropy cannot repair what it believes
// was delivered. The common way to reach this state is the responder side of
// RegisterPeer, where a failed AcceptStreamByID(streams.StreamSwarm) returns without attaching
// and without retrying, so the peer stays absent for the life of the session.
//
// Callers that legitimately treat an absent peer as a no-op should compare
// with errors.Is rather than ignoring every error from Send.
var ErrPeerNotRegistered = errors.New("swarm transport: peer not registered")

// Transport bridges aether sessions to the swarm.Transport
// interface. It owns one dedicated aether stream per connected peer and
// routes swarm frames over it.
//
// Frame format on the wire: [length: uint32 BE][frame bytes]. The length
// prefix lets the reader recover from partial reads and stream boundaries.
type Transport struct {
	localID swarm.NodeID

	mu       sync.RWMutex
	peers    map[swarm.NodeID]*peerState
	receiver func(from swarm.NodeID, frame []byte)
	onJoin   func(id swarm.NodeID)
	onLeave  func(id swarm.NodeID)
	onReopen func(id swarm.NodeID)
	onAttach func(id swarm.NodeID)
	onEnd    func(id swarm.NodeID)

	// stopped is set by Stop under mu. attachPeer refuses once it is set:
	// spawning a read loop after Stop has begun would both leak the
	// goroutine past shutdown and race wg.Add against wg.Wait.
	stopped bool
	// wg counts live per-peer read loops so Stop can JOIN them rather than
	// merely signalling them. Without it Stop returns while a read loop is
	// still inside the OnReceive callback, delivering a frame into a swarm
	// engine the caller has already torn down.
	wg sync.WaitGroup

	cancel context.CancelFunc
	ctx    context.Context
}

// peerState is per-peer state inside Transport. Each peer has
// exactly one dedicated swarm stream; reads happen on a per-peer goroutine.
// stream is guarded by the transport's mu and is nil while readLoop reopens it
// (reopenPeer), when Send answers ErrPeerNotRegistered and Peers leaves the peer out.
type peerState struct {
	id      swarm.NodeID
	session aether.Session
	stream  aether.Stream
	cancel  context.CancelFunc
}

// New constructs the transport for a node whose swarm
// NodeID is localID. Use RegisterPeer / UnregisterPeer to attach aether
// sessions as the ConnectionManager establishes them.
func New(localID swarm.NodeID) *Transport {
	ctx, cancel := context.WithCancel(context.Background())
	return &Transport{
		localID: localID,
		peers:   make(map[swarm.NodeID]*peerState),
		ctx:     ctx,
		cancel:  cancel,
	}
}

// Stop shuts down all peer read loops, closes streams, and WAITS for the read
// loops to finish.
//
// The wait is the point. Cancelling a read loop's context only asks it to
// stop; the loop may be inside the OnReceive callback at that instant, and
// that callback reaches into the swarm engine the caller is shutting down.
// Returning before the join makes "transport stopped" a claim the transport
// cannot honour — the map is empty and the frame still lands afterwards.
//
// Idempotent, and safe to call concurrently with itself.
func (t *Transport) Stop() {
	t.cancel()
	t.mu.Lock()
	t.stopped = true
	for _, p := range t.peers {
		if p.cancel != nil {
			p.cancel()
		}
		if p.stream != nil {
			_ = streams.CloseAbandoned(p.stream)
		}
	}
	t.peers = make(map[swarm.NodeID]*peerState)
	// Released BEFORE the join: a read loop's teardown
	// (unregisterPeerInstance) takes this same lock, so waiting while
	// holding it deadlocks shutdown outright.
	t.mu.Unlock()

	t.wg.Wait()
}

// LocalID implements swarm.Transport.
func (t *Transport) LocalID() swarm.NodeID { return t.localID }

// Send implements swarm.Transport. Writes the framed payload to the peer's
// dedicated swarm stream.
//
// Returns ErrPeerNotRegistered when the peer has no stream on this transport.
// Returning nil there would make an unreachable peer indistinguishable from a
// delivered frame.
func (t *Transport) Send(to swarm.NodeID, frame []byte) error {
	t.mu.RLock()
	p, known := t.peers[to]
	var stream aether.Stream
	if known {
		stream = p.stream
	}
	t.mu.RUnlock()
	streamOk := stream != nil
	if !known || !streamOk {
		log.Printf("[SWARM] Send: SKIP peer=%s known=%v streamOk=%v bytes=%d", truncID(string(to)), known, streamOk, len(frame))
		return fmt.Errorf("%w: peer=%s known=%v streamOk=%v", ErrPeerNotRegistered, truncID(string(to)), known, streamOk)
	}
	ctx, cancel := context.WithTimeout(t.ctx, sendTimeout)
	defer cancel()
	err := sendFramed(ctx, stream, frame)
	if err != nil {
		log.Printf("[SWARM] Send: FAILED peer=%s bytes=%d err=%v", truncID(string(to)), len(frame), err)
	} else {
		log.Printf("[SWARM] Send: ok peer=%s bytes=%d", truncID(string(to)), len(frame))
	}
	return err
}

// Broadcast implements swarm.Transport. Sends to every registered peer and
// returns the joined errors of any that failed; a peer whose stream is absent
// counts as ErrPeerNotRegistered rather than being skipped silently.
//
// NOTE ON REACH: this method currently has NO callers. The swarm engine
// fans out via repeated Send (plumtrees/merkle) and its own
// plumtreesEngine.Broadcast, never through the Transport's. It is
// implemented here only to satisfy swarm.Transport. It reports failures anyway
// so that whoever wires it first does not inherit a method that returns nil
// unconditionally while discarding every error.
func (t *Transport) Broadcast(frame []byte) error {
	type target struct {
		id     swarm.NodeID
		stream aether.Stream
	}
	t.mu.RLock()
	targets := make([]target, 0, len(t.peers))
	for _, p := range t.peers {
		targets = append(targets, target{id: p.id, stream: p.stream})
	}
	t.mu.RUnlock()
	log.Printf("[SWARM] Broadcast: bytes=%d targets=%d", len(frame), len(targets))

	var errs []error
	for _, p := range targets {
		if p.stream == nil {
			errs = append(errs, fmt.Errorf("%w: peer=%s", ErrPeerNotRegistered, truncID(string(p.id))))
			continue
		}
		ctx, cancel := context.WithTimeout(t.ctx, sendTimeout)
		err := sendFramed(ctx, p.stream, frame)
		cancel()
		if err != nil {
			errs = append(errs, fmt.Errorf("peer=%s: %w", truncID(string(p.id)), err))
		}
	}
	return errors.Join(errs...)
}

// Peers implements swarm.Transport.
func (t *Transport) Peers() []swarm.NodeID {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]swarm.NodeID, 0, len(t.peers))
	for id, p := range t.peers {
		if p.stream != nil {
			out = append(out, id)
		}
	}
	return out
}

// OnReceive implements swarm.Transport. The callback is invoked from
// per-peer goroutines and must be safe for concurrent use.
func (t *Transport) OnReceive(fn func(from swarm.NodeID, frame []byte)) {
	t.mu.Lock()
	t.receiver = fn
	t.mu.Unlock()
}

// OnPeerJoin implements swarm.Transport.
func (t *Transport) OnPeerJoin(fn func(id swarm.NodeID)) {
	t.mu.Lock()
	t.onJoin = fn
	t.mu.Unlock()
}

// OnPeerLeave implements swarm.Transport.
func (t *Transport) OnPeerLeave(fn func(id swarm.NodeID)) {
	t.mu.Lock()
	t.onLeave = fn
	t.mu.Unlock()
}

// OnStreamReopened registers a callback invoked after a peer's stream has been
// reopened on its live session (reopenPeer). node's InitSwarm kicks an anti-entropy probe
// there: the frames the typed reset ended were lost with the stream, and onJoin
// alone only restores the peer in the engine's table. Not part of swarm.Transport.
func (t *Transport) OnStreamReopened(fn func(id swarm.NodeID)) {
	t.mu.Lock()
	t.onReopen = fn
	t.mu.Unlock()
}

// OnStreamAttached registers a callback invoked once a peer's swarm stream is in
// place (attachPeer), after onJoin, on the end that opens it and on the end that
// claims it. node's InitSwarm sends the join's anti-entropy probe and republishes this
// node's own record there: the claiming end's stream binds after RegisterPeer has
// returned, so a frame sent from the session hook finds no stream at that end
// (Send answers ErrPeerNotRegistered) and the record then reaches the peer only
// through the peer's repair pull, which the swarm engine applies without passing
// it on. Not part of swarm.Transport.
func (t *Transport) OnStreamAttached(fn func(id swarm.NodeID)) {
	t.mu.Lock()
	t.onAttach = fn
	t.mu.Unlock()
}

// OnStreamEnded registers a callback invoked once a peer's swarm stream has ended
// on its session for good: the read loop's own teardown (an ordinary end, or a
// reopen that found no next generation), after onLeave. UnregisterPeer, the attach
// of a newer session and Stop end a stream without it. A host that owns the
// session closes it there, so that its dialler connects to the peer again rather
// than keeping a session that carries no swarm frames. Not part of swarm.Transport.
func (t *Transport) OnStreamEnded(fn func(id swarm.NodeID)) {
	t.mu.Lock()
	t.onEnd = fn
	t.mu.Unlock()
}

// RegisterPeer attaches an aether session for a peer and binds the
// dedicated swarm stream (streams.StreamSwarm). Both sides of the
// session call RegisterPeer; deterministic role assignment by NodeID
// comparison decides which side calls OpenStream (pushes OPEN onto the
// wire) and which side calls AcceptStreamByID (claims the stream
// on arrival).
//
// Both sides MUST arm the StreamID-specific path: if the responder
// falls through to the dynamic FIFO AcceptStream loop, the swarm OPEN
// frame is grabbed by the RPC dynamic-stream handler in
// node's mesh_connection.go, which then unmarshals swarm protobuf as an
// RPCRequest and produces "invalid UTF-8" errors plus silent
// loss of every swarm frame on that peer.
//
// Registering a peer already attached on this same session is a no-op: the stream
// it holds stays. Another session replaces the previous stream and goroutine via
// attachPeer.
func (t *Transport) RegisterPeer(ctx context.Context, peerID swarm.NodeID, session aether.Session) error {
	log.Printf("[SWARM] RegisterPeer: entry peer=%s session=%v", truncID(string(peerID)), session != nil)
	if session == nil {
		log.Printf("[SWARM] RegisterPeer: ERROR nil session peer=%s", truncID(string(peerID)))
		return fmt.Errorf("swarm transport: nil session for peer %s", peerID)
	}

	selfID := string(t.localID)
	peerIDStr := string(peerID)

	t.mu.RLock()
	p, attached := t.peers[peerID]
	attached = attached && p.session == session
	t.mu.RUnlock()
	if attached {
		log.Printf("[SWARM] RegisterPeer: peer=%s already attached on this session", truncID(peerIDStr))
		return nil
	}

	// Deterministic tie-break: the lower NodeID is the initiator and
	// calls OpenStream, which is what pushes the OPEN frame on
	// the wire. The higher NodeID is the responder and arms
	// AcceptStreamByID(streams.StreamSwarm) so the OPEN is claimed by the
	// StreamID-specific waiter rather than the FIFO dynamic-stream
	// handler. A second OpenStream of the ID while the first stream lives
	// answers aether.ErrDuplicateStreamID and opens nothing.
	if selfID < peerIDStr {
		// Initiator: OpenStream is fast (it just pushes the OPEN frame),
		// so keep it synchronous.
		stream, err := session.OpenStream(ctx, StreamConfig())
		if err != nil {
			log.Printf("[SWARM] RegisterPeer: OpenStream(%d) FAILED peer=%s: %v", streams.StreamSwarm, truncID(peerIDStr), err)
			return fmt.Errorf("swarm transport: open stream for %s: %w", peerID, err)
		}
		log.Printf("[SWARM] RegisterPeer: OpenStream(%d) ok peer=%s streamID=%d (initiator)", streams.StreamSwarm, truncID(peerIDStr), stream.StreamID())
		t.attachPeer(peerID, session, stream)
		log.Printf("[SWARM] RegisterPeer: attachPeer returned peer=%s", truncID(peerIDStr))
		return nil
	}

	// Responder — AcceptStreamByID(streams.StreamSwarm) blocks up to 30s
	// waiting for the peer's OPEN. RegisterPeer fires from the session hook BEFORE this
	// session's keepalive/gossip/bidi service goroutines start, so blocking here
	// for a slow or older-binary peer would stall the entire session's startup (up
	// to 30s of no keepalive/gossip). Arm the accept + attach in a goroutine so
	// RegisterPeer returns immediately; the swarm stream binds whenever the OPEN
	// arrives. ctx is the long-lived runtime ctx, so the goroutine lives exactly
	// as long as it should and exits on session/runtime teardown.
	go func() {
		acceptCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		stream, err := session.AcceptStreamByID(acceptCtx, streams.StreamSwarm)
		if err != nil {
			log.Printf("[SWARM] RegisterPeer: AcceptStreamByID(%d) FAILED peer=%s: %v", streams.StreamSwarm, truncID(peerIDStr), err)
			return
		}
		log.Printf("[SWARM] RegisterPeer: AcceptStreamByID(%d) ok peer=%s streamID=%d (responder, async)", streams.StreamSwarm, truncID(peerIDStr), stream.StreamID())
		t.attachPeer(peerID, session, stream)
		log.Printf("[SWARM] RegisterPeer: attachPeer returned peer=%s (async)", truncID(peerIDStr))
	}()
	return nil
}

// AcceptPeer registers a peer using an already-accepted incoming swarm
// stream. Called by the consumer's AcceptStream loop when it identifies
// an incoming stream as belonging to the swarm protocol.
func (t *Transport) AcceptPeer(peerID swarm.NodeID, session aether.Session, stream aether.Stream) {
	t.attachPeer(peerID, session, stream)
}

// UnregisterPeer closes the peer's swarm stream and removes it from the
// transport. Subsequent Send calls to this peer are silently dropped.
func (t *Transport) UnregisterPeer(peerID swarm.NodeID) {
	t.mu.Lock()
	p, ok := t.peers[peerID]
	if !ok {
		t.mu.Unlock()
		return
	}
	delete(t.peers, peerID)
	onLeave := t.onLeave
	t.mu.Unlock()

	if p.cancel != nil {
		p.cancel()
	}
	if p.stream != nil {
		_ = streams.CloseAbandoned(p.stream)
	}
	if onLeave != nil {
		onLeave(peerID)
	}
}

// unregisterPeerInstance removes the peer ONLY if the current map entry is
// still this exact *peerState. It is the teardown for readLoop.
//
// Why the identity check matters: a grade upgrade (WS → noise-UDP) promotes a
// new session for the same peerID. Its session hook calls RegisterPeer →
// attachPeer, which cancels THIS (old-WS) loop's ctx and installs the new noise
// peer at t.peers[peerID]. This loop then exits and runs its deferred teardown.
// The unconditional UnregisterPeer(peerID) would delete whatever now sits at
// peerID — the freshly-installed NOISE peer — and fire onLeave, dropping the
// promoted session from the transport: every subsequent Send SKIPs (known=false)
// and the δ-CRDT anti-entropy pump never writes a frame to the noise session.
// onLeave also drops the peer from the swarm gossip target sets, so its
// fleet.peer record stops propagating and the AddressTable loses the peer's
// noise-UDP dial candidate — the direct path is then never re-dialed (its
// upgrade-walker wake never fires). The promoted session does NOT self-recover:
// the stall detector gates on in-flight data, so a purely idle path never trips
// it. Guarding on instance identity leaves the newer peer intact. Mirrors the
// expected-session guard in node's unregisterMeshSession.
//
// The public UnregisterPeer keeps its force-remove semantics for the genuine
// session-LEAVE hook (node's swarm_integration.go), which intends to remove whatever
// session is current for the peer.
func (t *Transport) unregisterPeerInstance(p *peerState) {
	t.mu.Lock()
	if cur, ok := t.peers[p.id]; !ok || cur != p {
		// A newer session already replaced this peer entry — leave it intact.
		t.mu.Unlock()
		return
	}
	delete(t.peers, p.id)
	onLeave, onEnd := t.onLeave, t.onEnd
	t.mu.Unlock()

	if p.cancel != nil {
		p.cancel()
	}
	if p.stream != nil {
		_ = streams.CloseAbandoned(p.stream)
	}
	if onLeave != nil {
		onLeave(p.id)
	}
	if onEnd != nil {
		onEnd(p.id)
	}
}

// attachPeer installs the peer + spawns its read goroutine. Replaces any
// existing entry for the same peerID (and tears down the prior stream).
func (t *Transport) attachPeer(peerID swarm.NodeID, session aether.Session, stream aether.Stream) {
	t.mu.Lock()
	if t.stopped {
		// Attaching after Stop would leak a read loop past shutdown and race
		// wg.Add against the wg.Wait already in progress. Close the stream
		// we were handed rather than silently retaining it.
		t.mu.Unlock()
		if stream != nil {
			_ = streams.CloseAbandoned(stream)
		}
		log.Printf("[SWARM] attachPeer: REFUSED peer=%s — transport stopped", truncID(string(peerID)))
		return
	}
	if existing, ok := t.peers[peerID]; ok {
		if existing.cancel != nil {
			existing.cancel()
		}
		if existing.stream != nil {
			_ = streams.CloseAbandoned(existing.stream)
		}
	}
	pctx, pcancel := context.WithCancel(t.ctx)
	p := &peerState{
		id:      peerID,
		session: session,
		stream:  stream,
		cancel:  pcancel,
	}
	t.peers[peerID] = p
	onJoin, onAttach := t.onJoin, t.onAttach
	peerCount := len(t.peers)
	// Counted while still holding mu, so it cannot race the wg.Wait that a
	// concurrent Stop performs after releasing the lock.
	t.wg.Add(1)
	t.mu.Unlock()

	log.Printf("[SWARM] attachPeer: installed peer=%s onJoin=%v totalPeers=%d", truncID(string(peerID)), onJoin != nil, peerCount)
	if onJoin != nil {
		onJoin(peerID)
		log.Printf("[SWARM] attachPeer: onJoin callback fired peer=%s", truncID(string(peerID)))
	}
	go t.readLoop(pctx, p, stream)
	// After the read loop starts, so the answers to what the callback sends are
	// read as they arrive.
	if onAttach != nil {
		onAttach(peerID)
	}
}

// reopenPeer replaces ended, which a typed reset has taken off both ends of the
// session, with the stream's next generation and returns it, or nil when there is
// none. While it runs the peer is out of the engine (onLeave) and Send answers
// ErrPeerNotRegistered, so the engine does not count on frames no stream can carry;
// the entry stays in t.peers, because UnregisterPeer, attachPeer of a newer session
// and Stop find it there and end this wait by cancelling ctx. The lower NodeID opens
// and the higher claims by ID, as RegisterPeer does; a peer with no consumer claiming
// answers the OPEN with RESET(ResetRefused), the same typed end, at the opener's
// growing wait. onJoin and onReopen fire once the new stream is in place.
func (t *Transport) reopenPeer(ctx context.Context, p *peerState, ended aether.Stream, r *streams.Reopener) aether.Stream {
	t.mu.Lock()
	if cur, ok := t.peers[p.id]; !ok || cur != p {
		t.mu.Unlock()
		return nil
	}
	p.stream = nil
	onLeave := t.onLeave
	t.mu.Unlock()
	if onLeave != nil {
		onLeave(p.id)
	}
	// The stream has left, so this writes nothing and returns any credit its queue
	// still holds.
	_ = ended.Reset(aether.ResetCancel)

	fresh, err := r.Reopen(ctx)
	if err != nil {
		log.Printf("[SWARM] reopen ended peer=%s: %v", truncID(string(p.id)), err)
		return nil
	}
	t.mu.Lock()
	if cur, ok := t.peers[p.id]; t.stopped || !ok || cur != p {
		t.mu.Unlock()
		_ = fresh.Reset(aether.ResetCancel)
		return nil
	}
	p.stream = fresh
	onJoin, onReopen := t.onJoin, t.onReopen
	t.mu.Unlock()
	log.Printf("[SWARM] readLoop: stream reopened peer=%s streamID=%d", truncID(string(p.id)), fresh.StreamID())
	if onJoin != nil {
		onJoin(p.id)
	}
	if onReopen != nil {
		onReopen(p.id)
	}
	return fresh
}

// readLoop is the per-peer reader. Receives whole frames from the
// aether stream and invokes the registered OnReceive callback.
//
// aether.Stream.Receive delivers payload-sized chunks already, so no
// length prefixing is needed at this layer — each Receive call yields
// one logical swarm frame.
//
// stream is this goroutine's reference to p.stream, which only this goroutine
// replaces (reopenPeer), so the blocking Receive holds no lock. A typed reset
// (streams.TypedEnd) reopens the stream on the live session; any other end tears the
// peer down.
func (t *Transport) readLoop(ctx context.Context, p *peerState, stream aether.Stream) {
	// Deferred FIRST so it runs LAST: Stop's join must not be released until
	// the peer teardown below has also finished.
	defer t.wg.Done()
	defer t.unregisterPeerInstance(p)
	log.Printf("[SWARM] readLoop: entry peer=%s streamID=%d", truncID(string(p.id)), stream.StreamID())

	var reopener *streams.Reopener
	if p.session != nil {
		r := streams.NewReopener(p.session, string(t.localID) < string(p.id), StreamConfig())
		reopener = &r
	}
	firstFrame := true
	for {
		frame, err := stream.Receive(ctx)
		if err != nil {
			log.Printf("[SWARM] readLoop: Receive exit peer=%s: %v", truncID(string(p.id)), err)
			if reopener == nil || !streams.TypedEnd(err) {
				return
			}
			if stream = t.reopenPeer(ctx, p, stream, reopener); stream == nil {
				return
			}
			firstFrame = true
			continue
		}
		if firstFrame {
			log.Printf("[SWARM] readLoop: FIRST frame received peer=%s bytes=%d", truncID(string(p.id)), len(frame))
			firstFrame = false
		}
		log.Printf("[SWARM] readLoop: frame peer=%s bytes=%d", truncID(string(p.id)), len(frame))
		t.mu.RLock()
		fn := t.receiver
		t.mu.RUnlock()
		if fn != nil {
			fn(p.id, frame)
		} else {
			log.Printf("[SWARM] readLoop: WARNING no receiver fn registered peer=%s", truncID(string(p.id)))
		}
	}
}

// sendFramed wraps Stream.Send so future encoding changes (e.g. adding a
// per-frame envelope for compression hints) have a single chokepoint.
func sendFramed(ctx context.Context, s aether.Stream, payload []byte) error {
	return s.Send(ctx, payload)
}

// StreamConfig returns the aether.StreamConfig used for the
// dedicated swarm protocol stream per peer: streams.StreamSwarm, in
// aether's application band (IDs >= 100). Reliable + interactive class
// so eager push, IHave and graft frames don't queue behind bulk content
// fetches.
func StreamConfig() aether.StreamConfig {
	return aether.StreamConfig{
		StreamID:     streams.StreamSwarm,
		Reliability:  aether.ReliableOrdered,
		Priority:     128,
		LatencyClass: aether.ClassINTERACTIVE,
	}
}

// truncID returns the first 12 characters of a node ID plus "..." for logging.
func truncID(id string) string {
	if len(id) > 12 {
		return id[:12] + "..."
	}
	return id
}
