/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package node

import (
	"context"
	"log"
	"net"
	"slices"
	"sync/atomic"

	"github.com/ORBTR/aether"
	"github.com/ORBTR/aether/adapter"
	"github.com/bbmumford/loom/core/directory/gossip"
	"github.com/bbmumford/loom/core/streams"
)

// Mesh session-establishment counters, exposed as mesh_initiator_sessions /
// mesh_responder_sessions. They exist to make the resumption gap documented at
// DialAndAcceptMesh a RUNTIME fact rather than a source reading: every initiator
// session counted here was established by wrapping an already-dialled net.Conn,
// which is precisely the path that cannot reach aether's tryResumeDial.
//
// ⚠ Deliberately NOT a mesh_resume_attempted counter. Nothing on this path can
// increment one, so it would read 0 by construction — a tautology that looks
// like evidence. These two count something that can come out either way, and
// the bypass is established by the capability census in runtime.go plus the
// fact that SetupMeshSession below has no resume call in it at all.
var meshInitiatorSessions, meshResponderSessions uint64

// SetSessionOptions overrides the Aether SessionOptions used by every
// subsequent call to SetupMeshSession. Call before the first peer session
// is created so tuning (idle timeout, max streams, congestion algo, etc.)
// reaches production; sessions already in flight are not affected.
func (rt *Runtime) SetSessionOptions(opts aether.SessionOptions) {
	rt.sessionOpts = opts
}

// SessionOptions returns the current Aether SessionOptions snapshot.
func (rt *Runtime) SessionOptions() aether.SessionOptions {
	return rt.sessionOpts
}

// meshPeerID says what the conn under a mesh session proved about the node ID
// the session is built under. setupMeshSession builds a provedPeerID session
// through the adapter factory that joins that node's per-peer ledgers, which
// every session to the node shares, and a statedPeerID session through the
// factory that gives it ledgers of its own, so a remote stating another node's
// ID can neither fill that node's per-peer memory room nor send that node's
// streams a typed reset.
type meshPeerID bool

const (
	provedPeerID meshPeerID = true
	statedPeerID meshPeerID = false
)

// meshSessionFactory is the adapter factory setupMeshSession builds a session
// under peerID through.
func meshSessionFactory(peerID meshPeerID) func(net.Conn, aether.Protocol, aether.NodeID, aether.NodeID, aether.SessionOptions) (aether.Session, error) {
	if peerID == provedPeerID {
		return adapter.NewSessionForProtocol
	}
	return adapter.NewSessionForStatedPeer
}

// dialedPeerID is what a dial over proto proves about the node ID it was made
// for, which DialAndAcceptMesh builds the session under. A Noise-UDP dial (the
// hole punch's included), a QUIC dial or a WebSocket dial (the hijack fallback
// included) returns a conn only after the remote proved it holds that node's
// key. A TLS dial reaches DialAndAcceptMesh only through dialWithProtocol, which
// returns its conn only after the seed's join proof (finishSeedJoin) showed the
// seed holds the key of the node ID it answered with, and refuses an answer
// naming any node but the one dialled (provedTLSDial). A gRPC dial sends this
// node's signed identity and checks none from the server, which the session
// names by the dial target's ID, so it builds under statedPeerID.
func dialedPeerID(proto Protocol) meshPeerID {
	if proto == ProtoGRPC {
		return statedPeerID
	}
	return provedPeerID
}

// SetupMeshSession creates the appropriate transport adapter for the
// connection and returns it once its wire version set is chosen and selects
// a gossip profile. nodeID must be the identity the conn's transport proved
// (the Noise handshake, the QUIC peer certificate, the WebSocket dial's signed
// headers, the seed join proof, an accepted gRPC caller's signed metadata):
// SetupMeshSession builds under provedPeerID, and setupMeshSession takes the
// choice. The
// wire version set is negotiated by aether: a Noise conn carries the set its
// handshake chose, and a byte-stream session exchanges a preface offering the
// options' WireVersions, which this function sets to loom's entries
// (meshWireVersions) beside any the runtime's options carry, so a peer of
// another gossip codec, reconciliation profile or stream registry is refused
// before a stream exists.
//
// A byte-stream session runs its preface exchange on its own goroutines, so
// this function waits for the exchange to end (awaitMeshSessionProfile) and
// returns the refusal, with the session closed (closeRefusedMeshSession) and
// nothing counted, as its own error. DialAndAcceptMesh's failure branch
// (recordFailedMeshDial) runs only on this function's error: connectPeer
// credits the dial and marks the peer PeerConnecting before the hand-off, so
// a refusal that surfaced later would leave both as they are.
//
// Uses the options-accepting factory so runtime-level tuning (idle timeout,
// max concurrent streams, FEC/compression toggles, congestion algo, frame
// logging) reaches the adapter. Override via Runtime.SetSessionOptions
// before the first session is established.
func (rt *Runtime) SetupMeshSession(ctx context.Context, conn net.Conn, nodeID string,
	proto Protocol, isInitiator bool) (aether.Session, error) {
	return rt.setupMeshSession(ctx, conn, nodeID, proto, isInitiator, provedPeerID)
}

// setupMeshSession is SetupMeshSession with peerID, what the conn proved about
// nodeID (meshSessionFactory). DialAndAcceptMesh passes dialedPeerID(proto).
func (rt *Runtime) setupMeshSession(ctx context.Context, conn net.Conn, nodeID string,
	proto Protocol, isInitiator bool, peerID meshPeerID) (aether.Session, error) {

	// Map node Protocol to aether.Protocol
	transportProto := mapProtocol(proto)

	opts := rt.sessionOpts
	opts.WireVersions = meshWireVersions(opts.WireVersions)
	opts.ClaimedStreams = meshClaimedStreams(opts.ClaimedStreams)

	// Create transport-appropriate adapter
	session, err := meshSessionFactory(peerID)(conn, transportProto,
		rt.identity.NodeID, aether.NodeID(nodeID), opts)
	if err != nil {
		return nil, err
	}

	if _, err := awaitMeshSessionProfile(ctx, session); err != nil {
		closeRefusedMeshSession(ctx, session)
		return nil, err
	}

	// Count AFTER the session's set is chosen and selects a profile, so the
	// gauge measures sessions actually established rather than attempts — a
	// refused setup returns above and must not inflate the denominator the
	// resumption reading depends on.
	if isInitiator {
		atomic.AddUint64(&meshInitiatorSessions, 1)
	} else {
		atomic.AddUint64(&meshResponderSessions, 1)
	}

	dbgNodeIdentity.Printf("Aether session: local=%s remote=%s proto=%s initiator=%v",
		rt.identity.NodeID.Short(), truncID(nodeID), proto, isInitiator)
	log.Printf("[AETHER] Session created: nodeID=%s, proto=%s, initiator=%v",
		truncID(nodeID), proto, isInitiator)

	return session, nil
}

// meshClaimedStreams returns the stream IDs every mesh session's acceptor holds for an
// AcceptStreamByID however late it arms (aether.SessionOptions.ClaimedStreams): app, the
// runtime options' own claims, and loom's. Loom's are the setup streams, which the
// responder claims in AcceptMeshConnection and the gossip loops claim again after a
// typed reset (streamReopener), and the streams bound per peer pair, which the higher
// NodeID claims (meshswarm.Transport.RegisterPeer, meshdb's acceptor). AcceptMeshConnection
// runs an AcceptStream loop beside those claimants for the session's life, and without
// the claim that loop takes a stream whose claimant armed after aether.ByIDBacklogGrace
// and hands it to serveUnclaimedStream, which refuses it. setupMeshSession puts the
// result on the options of every session it builds, so a caller's SetSessionOptions
// cannot leave a claim out.
func meshClaimedStreams(app []uint64) []uint64 {
	own := []uint64{
		streams.StreamGossip, streams.StreamRPC, streams.StreamKeepalive,
		streams.StreamControl, streams.StreamReconcile,
		streams.StreamSwarm, streams.StreamMeshDB,
	}
	out := append([]uint64(nil), app...)
	for _, id := range own {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// awaitMeshSessionProfile returns the gossip profile a session's chosen wire
// version set selects (gossip.NegotiatedProfile), waiting for the set while
// the session is still choosing it: aether.SessionWireVersions returns on a
// byte-stream session when its preface exchange ends, bounded by aether's
// preface timeout, and at once on a Noise session, whose handshake chose the
// set before the conn existed. A set that selects no profile, which is what
// a refused or closed exchange leaves, returns the *gossip.WireProfileError.
// When ctx ends first the session is closed, which ends the wait, and ctx's
// error is returned; the wait's goroutine then completes into the buffered
// channel and exits.
func awaitMeshSessionProfile(ctx context.Context, s aether.Session) (gossip.Profile, error) {
	type outcome struct {
		profile gossip.Profile
		err     error
	}
	done := make(chan outcome, 1)
	go func() {
		profile, err := gossip.NegotiatedProfile(meshSessionWireVersions(s))
		done <- outcome{profile, err}
	}()
	select {
	case o := <-done:
		return o.profile, o.err
	case <-ctx.Done():
		_ = s.Close()
		return gossip.Profile{}, ctx.Err()
	}
}

// closeRefusedMeshSession closes a session whose chosen set selected no
// gossip profile, after letting the session finish refusing its peer. A
// byte-stream session that refused the peer's preface chose nothing and is
// closing itself: aether's TCPSession.readLoop holds the conn open until this
// side's own preface write has returned, so the peer reads both offers and
// refuses on the same entry instead of reading a bare end of stream. A Close
// here before that write returned, or the conn.Close that DialAndAcceptMesh's
// failure branch runs next, ends the conn under the write and the peer sees
// only the end of stream. So for a session that chose nothing this function
// waits for the session's own close signal, bounded by ctx, and closes the
// session only then (a no-op when the session closed itself). A session that
// chose a set and still selected no profile is not closing itself, so it is
// closed at once; the wait is bounded by ctx and by aether's own preface
// deadline, which ends the exchange and closes the session when the peer
// never reads this side's preface.
func closeRefusedMeshSession(ctx context.Context, s aether.Session) {
	set, _ := aether.SessionWireVersions(s)
	if cs, ok := s.(interface{ CloseSignal() <-chan struct{} }); ok && len(set.Entries()) == 0 {
		select {
		case <-cs.CloseSignal():
		case <-ctx.Done():
		}
	}
	_ = s.Close()
}

// AcceptIncomingMeshSession handles an incoming transport session by creating
// the Aether adapter and registering it with the connection manager.
//
// serviceName, region, and roles are optional: supply them when the caller
// learned the peer's advertised identity during transport setup (e.g., HTTP
// headers on a WS upgrade carry X-VL1-Region / X-VL1-Service-Name /
// X-VL1-Roles). When region is non-empty it populates peer.peerRegion at
// accept-time so the role-affinity sameRegion tier and cross-region budget
// are evaluated correctly on the very next Rebalance tick; otherwise the
// receiver waits up to a scanAndConnect cycle (20s) for the next swarm
// PeerRecord to fill it in.
func (rt *Runtime) AcceptIncomingMeshSession(ctx context.Context, conn net.Conn,
	nodeID string, proto Protocol, bootstrapHost string, serviceName, region, roles string) {

	dbgNodeTLS.Printf("incoming Aether session: node=%s proto=%s", truncID(nodeID), proto)
	session, err := rt.SetupMeshSession(ctx, conn, nodeID, proto, false)
	if err != nil {
		dbgNodeTLS.Printf("Aether setup failed for %s: %v", truncID(nodeID), err)
		log.Printf("[AETHER] Setup failed for %s: %v", truncID(nodeID), err)
		closeDiscarded(conn)
		return
	}

	if rt.connMgr != nil {
		// AcceptMeshConnection logs a refusal and closes the session before it
		// returns the error, and an accepted session owes no dial accounting, so
		// the result is not acted on here.
		_ = rt.connMgr.AcceptMeshConnection(ctx, AcceptMeshConnectionOpts{
			Session:       session,
			NodeID:        nodeID,
			Region:        region,
			Proto:         proto,
			IsInitiator:   false,
			BootstrapHost: bootstrapHost,
			ServiceName:   serviceName,
			Roles:         roles,
			Partition:     transportPartitionOf(conn),
		})
	}
}

// DialAndAcceptMesh dials a peer and starts the connection lifecycle.
// Used by connectPeer in the ConnectionManager.
//
// serviceName and roles are optional: supply when known from reach record
// attrs or a bootstrap handshake response; drives the pre-publish of the
// peer's Member record so it doesn't appear as "(unresolved)" while its own
// gossip catches up.
// ownsConnectingState distinguishes the one caller that put the peer into
// PeerConnecting from the three that did not. connectPeer sets that state
// immediately before handing off here, so only its dial may clear it on
// failure; the upgrade walker, hole puncher and multipath dialer all reach
// this function for peers whose connecting state, if any, belongs to a
// concurrent connectPeer.
type ownsConnectingState bool

const (
	dialOwnsConnectingState    ownsConnectingState = true
	dialBorrowsConnectingState ownsConnectingState = false
)

func (rt *Runtime) DialAndAcceptMesh(ctx context.Context, conn net.Conn,
	nodeID string, region string, proto Protocol, bootstrapHost string, serviceName, roles string,
	owns ownsConnectingState) {

	session, err := rt.setupMeshSession(ctx, conn, nodeID, proto, true, dialedPeerID(proto))
	if err != nil {
		log.Printf("[AETHER] Dial setup failed for %s: %v", truncID(nodeID), err)
		closeDiscarded(conn)
		rt.recordFailedMeshDial(nodeID, proto, owns)
		return
	}

	// SESSION RESUMPTION: the ordinary noise-UDP mesh dial DOES attempt aether's
	// 0.5-RTT resume, so no resume call belongs here.
	// The chain is dialWithProtocol -> Runtime.dialNoiseUDP (runtime.go) ->
	// tr.Dial -> aether's NoiseTransport.Dial, which runs tryResumeDial. So by
	// the time a conn reaches DialAndAcceptMesh the resume attempt has already
	// happened or been declined upstream.
	//
	// ⚠ THIS FUNCTION'S PARAMETER IS A net.Conn and the call sites pass
	// baseConn.Conn, which READS like a raw socket dialled locally. It is not —
	// it is the connection returned by the resume-capable transport dial, with
	// the aether.BaseConnection wrapper stripped off. Tracing SetupMeshSession
	// downward shows no ticket lookup because the dial happened one layer UP,
	// before the handoff, so a conn parameter has to be followed back to its
	// origin to say what its dial did.
	//
	// Every caller of this function reaches the resume-capable dial for
	// noise-UDP first:
	//
	//   ConnectionManager.connectPeer        <- dialWithProtocol
	//   ConnectionManager.dialAdditionalPath <- dialWithProtocol
	//   ConnectionManager.probeUpgrade       <- dialWithProtocol
	//   ConnectionManager.attemptHolePunch   <- nat.ExecutePunch, whose dial
	//                                           closure IS rt.dialNoiseUDP
	//
	// The hole-punch case hands over a NAT-punched socket, and it still takes
	// the resume attempt: the punch coordinator is handed a dial closure that
	// routes through the same transport. Each of these paths converges on
	// dialNoiseUDP -> tr.Dial -> NoiseTransport.Dial, takes its resume attempt
	// there, and then hands the unwrapped conn down here to be re-wrapped as
	// the mesh-level session.
	//
	// Two more sites dial noise-UDP through that chain, so they take the resume
	// attempt as well, but they return the connection to their own caller and
	// never reach this function: TopologyRouter.dialDirect, through
	// dialWithProtocol, and Runtime.DialByProtocol, through dialNoiseUDP.

	if rt.connMgr != nil {
		err := rt.connMgr.AcceptMeshConnection(ctx, AcceptMeshConnectionOpts{
			Session:       session,
			NodeID:        nodeID,
			Region:        region,
			Proto:         proto,
			IsInitiator:   true,
			BootstrapHost: bootstrapHost,
			ServiceName:   serviceName,
			Roles:         roles,
			Partition:     transportPartitionOf(conn),
		})
		// AcceptMeshConnection returns an error only from its own profile
		// check, before it records anything for the peer and with the session
		// closed, so the dial failed the same way as a refused setup.
		if err != nil {
			log.Printf("[AETHER] Dial refused for %s: %v", truncID(nodeID), err)
			closeDiscarded(conn)
			rt.recordFailedMeshDial(nodeID, proto, owns)
		}
	}
}

// recordFailedMeshDial is DialAndAcceptMesh's failure branch: the transport
// dial completed and the mesh session was refused, so the path failed. It
// debits the per-(peer, protocol) dial ladder for every caller, because the
// dial sites (connectPeer, dialAdditionalPath, probeUpgrade, attemptHolePunch)
// credit recordDialSuccess the moment dialWithProtocol returns a conn, which
// clears that ladder; without this debit a peer that accepts connections and
// refuses every session is re-dialled at the base delay with no back-off. The
// ladder is keyed by (peer, protocol), not by the dialer, so the debit does
// not depend on who initiated.
//
// The connecting state is cleared only for the dial that owns it, which is
// connectPeer's: it marks the peer PeerConnecting before the hand-off, and
// resetConnectingState checks the STATE, not who set it, so a borrowing dial
// (the walker, hole punch or multipath dialer) that failed while connectPeer
// had concurrently marked the same peer PeerConnecting would otherwise clear
// that live attempt and scanAndConnect would re-dial a peer already being
// dialled.
func (rt *Runtime) recordFailedMeshDial(nodeID string, proto Protocol, owns ownsConnectingState) {
	if rt.connMgr == nil {
		return
	}
	rt.connMgr.recordDialFailure(nodeID, proto)
	if bool(owns) {
		rt.connMgr.resetConnectingState(nodeID)
	}
}

// mapProtocol converts node.Protocol to aether.Protocol.
// mapProtocol selects the aether transport adapter for a node protocol.
//
// 🔴 LOSSY BY DESIGN — DO NOT KEY PER-PROTOCOL STATE ON THE RESULT. ProtoTLS
// and ProtoWebSocket both return aether.ProtoWebSocket because they share one
// reliable-stream adapter, so the output cannot distinguish them. Used as a map
// key it merges two dial paths into one bucket and a failure on either
// suppresses both. Where a key is wanted, use the node Protocol directly —
// dialKeyFor in multipath_dial.go is the shape to copy.
func mapProtocol(p Protocol) aether.Protocol {
	switch p {
	case ProtoNoiseUDP:
		return aether.ProtoNoise
	case ProtoQUIC:
		return aether.ProtoQUIC
	case ProtoWebSocket:
		return aether.ProtoWebSocket
	case ProtoGRPC:
		return aether.ProtoGRPC
	case ProtoTLS:
		return aether.ProtoWebSocket // TLS uses same adapter as WS (both reliable stream)
	default:
		return aether.ProtoUnknown
	}
}
