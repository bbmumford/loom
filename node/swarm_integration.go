/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"github.com/bbmumford/loom/core/directory/gossip"
	"log"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ORBTR/aether"
	"github.com/bbmumford/loom/directory"
	"github.com/bbmumford/loom/meshswarm"
	"github.com/bbmumford/loom/pkg/rpc"
	"github.com/bbmumford/loom/ports"
	"github.com/bbmumford/route"
	"github.com/bbmumford/swarm"
	swarmpb "github.com/bbmumford/swarm/proto/pb"
)

// SwarmIntegration aggregates the swarm-side wiring on Runtime: the
// swarm.Node, the unified PeerPublisher, and the RoleTable +
// AddressTable subscribers that index incoming PeerRecords.
//
// Callers move from `cache.Roles` + reach lookup paths to this substrate one
// call site at a time (mesh_session_finder, peer_connections.pickPath, etc.);
// each switch-over is independent.
type SwarmIntegration struct {
	Node         swarm.Node
	Publisher    *PeerPublisher
	RoleTable    *RoleTable
	AddressTable *AddressTable
	Transport    *meshswarm.Transport
	trustGate    *trustGateCounters // non-nil when Config.SwarmTrustMode is observe/enforce
	trustShadow  *TrustShadow       // non-nil only in "observe" mode; mirrors accepted records for parity
	// observers is the TrustPolicy the observer-attestation gate asks
	// (anchorObserverPolicy over RoleTable); InitSwarm builds it, and tests
	// read it to judge what the wired gate admits.
	observers *directory.Policy
}

// trustGateCounters records the inbound trust-gate outcome on the swarm
// convergence path. checked = signature-verified records that reached the gate;
// wouldReject = records whose NodeID did not bind to their key under the aether
// scheme. In observe mode a would-reject record is still accepted, so the ratio
// is the shadow-parity evidence an operator reads before setting
// SwarmTrustMode to "enforce".
type trustGateCounters struct {
	checked     atomic.Uint64
	wouldReject atomic.Uint64
	enforce     bool
}

// TrustGateStats reports (checked, wouldReject) for the inbound trust gate, or
// (0,0) when it is off. A non-zero wouldReject in observe mode means the fleet
// is not yet safe to move Config.SwarmTrustMode to "enforce".
func (si *SwarmIntegration) TrustGateStats() (checked, wouldReject uint64) {
	if si == nil || si.trustGate == nil {
		return 0, 0
	}
	return si.trustGate.checked.Load(), si.trustGate.wouldReject.Load()
}

// ShadowStats reports the trust shadow's (checked, wouldReject, dropped), or
// zeros when no shadow is running (any mode but "observe"). Read alongside
// TrustGateStats to judge whether the seed is complete enough to move to enforce.
func (si *SwarmIntegration) ShadowStats() (checked, rejected, dropped uint64) {
	if si == nil {
		return 0, 0, 0
	}
	return si.trustShadow.Stats()
}

// ShadowParity compares the authoritative live directory against the trust
// shadow's Swarm-backed projection over one partition + role set, returning the
// per-capability report. It returns (nil, nil) when no shadow is running. A
// report whose InParity() is false means the Swarm directory does not yet
// reproduce the live directory — the LAD→Swarm cutover must not proceed on it.
func (si *SwarmIntegration) ShadowParity(ctx context.Context, authoritative ports.LiveDirectory, partition ports.Partition, roles []string) (*directory.ShadowReport, error) {
	if si == nil || si.trustShadow == nil {
		return nil, nil
	}
	return directory.CompareDirectories(ctx, authoritative, si.trustShadow.Directory(), partition, roles)
}

// swarmTrustPolicy returns the PolicyConfig the trust gate and the trust
// shadow build their Policy from: the supplied one, or
// directory.BaselinePolicyConfig when it is nil, with every self-owned prefix
// present as an open rule. directory.Policy admits a self-owned rule it opens
// before any restricted rule, so no rule in the supplied config refuses a
// node's own PeerRecord, latency, mesh database member or route record. The
// result shares nothing with the supplied config, so the shadow's partitions
// never reach the composition root's value.
func swarmTrustPolicy(supplied *directory.PolicyConfig) directory.PolicyConfig {
	if supplied == nil {
		return directory.BaselinePolicyConfig()
	}
	cfg := supplied.Clone()
	have := make(map[string]bool, len(cfg.OpenPublishPrefixes))
	for _, p := range cfg.OpenPublishPrefixes {
		have[p] = true
	}
	for _, p := range directory.SelfOwnedPublishPrefixes {
		if !have[p] {
			cfg.OpenPublishPrefixes = append(cfg.OpenPublishPrefixes, p)
		}
	}
	return cfg
}

// swarmTrustGate builds the inbound trust gate from the runtime's Config:
// SwarmTrustMode picks the mode and SwarmTrustPolicy the trust material.
// InitSwarm wires the check as swarm's TrustCheck.
func (rt *Runtime) swarmTrustGate() (func(swarm.Record) error, *trustGateCounters) {
	return newSwarmTrustGate(rt.cfg.SwarmTrustMode, swarmTrustPolicy(rt.cfg.SwarmTrustPolicy))
}

// newSwarmTrustGate builds the inbound trust-gate check for the given mode
// from policyCfg, or returns (nil, nil) for a mode that names no gate, which
// InitSwarm refuses.
// The check runs TrustPolicy.AuthorizePublish on each signature-verified
// record: the NodeID must bind to its key under loom's aether scheme (for an
// observer attestation the bound identity is the observer, whose key signed
// the record) and the topic must match a publish rule in policyCfg. "observe"
// counts a would-reject and ACCEPTS (the shadow-parity step); "enforce"
// rejects.
//
// Loom's zero SwarmTrustMode "" is "enforce", so a composition that picks no
// mode stores no record its policy refuses. Under enforce a topic outside
// policyCfg is refused: with the
// baseline that admits a node's own PeerRecord, latency, mesh database member
// and route records, and the role takeover topics only once the composition
// root supplies its role entitlements (directory.WithRoleEntitlements).
func newSwarmTrustGate(mode string, policyCfg directory.PolicyConfig) (func(swarm.Record) error, *trustGateCounters) {
	if mode == "" {
		mode = "enforce"
	}
	if mode != "observe" && mode != "enforce" {
		return nil, nil
	}
	gate := &trustGateCounters{enforce: mode == "enforce"}
	// The principal below carries no partition, so the gate skips the
	// partition check; partition scope applies in the trust shadow, whose seed
	// adds the configured partitions.
	policy := directory.NewPolicy(policyCfg)
	check := func(r swarm.Record) error {
		bindID := r.NodeID
		if r.IsObserverAttestation() {
			bindID = r.ObserverNodeID
		}
		gate.checked.Add(1)
		pr := ports.Principal{NodeID: ports.NodeID(string(bindID)), PubKey: ed25519.PublicKey(r.PubKey)}
		// AuthorizePublish is the full pre-store authorization the ports.TrustPolicy
		// contract mandates for Swarm: NodeID↔key bind (VerifyNodeKey), partition
		// scope, and the topic publish rule — a superset of the bind-only
		// VerifyNodeKey check.
		if err := policy.AuthorizePublish(context.Background(), pr, ports.Topic(string(r.Topic))); err != nil {
			n := gate.wouldReject.Add(1)
			if n <= 10 || n%100 == 0 {
				log.Printf("[SWARM-TRUST-%s] topic=%q NodeID=%s rejected: %v (would-reject #%d)",
					mode, r.Topic, truncID(string(bindID)), err, n)
			}
			if gate.enforce {
				return err
			}
		}
		return nil
	}
	return check, gate
}

// InitSwarm wires the swarm engine + tables + publisher into the Runtime.
// Returns the SwarmIntegration on success. Idempotent: subsequent calls
// return the existing integration without re-initializing.
//
// Called from Runtime.Initialize after the identity is loaded and the
// rpc.Registry is built. The swarm engine is NOT auto-started — callers
// must Start() the swarm Node via the returned integration once the
// transport layer is up.
//
// No ctx parameter: every long-running site below (SessionHook,
// node.Start, publisher.run) binds to the process-lifetime rt.Context().
// Accepting a caller ctx would either be misleading (silently ignored)
// or actively wrong (closure capture surviving rt.cancel). See the
// rtCtx comment below.
func (rt *Runtime) InitSwarm(reg *rpc.Registry) (*SwarmIntegration, error) {
	log.Printf("[SWARM] InitSwarm: entry (existing=%v identity=%v)", rt.swarm != nil, rt.identity != nil)
	// Capture the reflection registry for the runtime role-activation
	// path (handler re-publish after a takeover activation).
	rt.rpcRegistry = reg
	if rt.swarm != nil {
		log.Printf("[SWARM] InitSwarm: returning existing integration")
		return rt.swarm, nil
	}
	if rt.identity == nil || rt.identity.PrivateKey == nil {
		log.Printf("[SWARM] InitSwarm: ERROR identity not set")
		return nil, ErrSwarmIdentityUnset
	}

	localID := swarm.NodeID(rt.identity.NodeID)
	log.Printf("[SWARM] InitSwarm: localID=%s", truncID(string(localID)))

	cfg := swarm.Config{
		NodeID:     localID,
		PrivKey:    ed25519.PrivateKey(rt.identity.PrivateKey),
		TreeDegree: 4,
		// One signed PeerRecord carries every operation a node executes, and
		// swarm's default of 16 KiB refuses a node with some 500 of them at
		// Publish: the node then stays absent from every RoleTable, and only its
		// own log line says so. This is held by the publisher and by every
		// receiver's inbound gate, so all nodes share the constant.
		MaxRecordBytes: peerRecordMaxBytes,
	}

	// Inbound trust gate: loom's TrustPolicy wired as swarm's TrustCheck
	// hook (see newSwarmTrustGate), which swarm.New requires. "" and
	// "enforce" reject; "observe" counts would-rejects without rejecting (the
	// shadow-parity step); any other mode is refused here.
	check, trustGate := rt.swarmTrustGate()
	if check == nil {
		log.Printf("[SWARM] InitSwarm: ERROR no trust gate for mode %q", rt.cfg.SwarmTrustMode)
		return nil, fmt.Errorf("%w: got %q", ErrSwarmTrustMode, rt.cfg.SwarmTrustMode)
	}
	cfg.TrustCheck = check
	log.Printf("[SWARM] InitSwarm: trust gate wired mode=%q (aether NodeID↔key bind)", rt.cfg.SwarmTrustMode)

	// Trust shadow (observe-only): mirror every accepted record into a
	// Swarm-backed directory so ShadowParity can compare its state against the
	// live LAD directory before the LAD→Swarm cutover. nil in every mode but
	// "observe"; the feed (cfg.OnAccepted below) is non-blocking, so it never
	// slows swarm accept. The seed is the gate's own trust material
	// (swarmTrustPolicy) plus the configured partitions — anything else
	// surfaces as a would-reject to observe.
	seed := swarmTrustPolicy(rt.cfg.SwarmTrustPolicy)
	for _, tc := range rt.cfg.Partitions {
		if tc.PartitionID != "" {
			seed.Partitions = append(seed.Partitions, tc.PartitionID)
		}
	}
	trustShadow, err := newTrustShadow(rt.Context(), rt.cfg.SwarmTrustMode,
		filepath.Join(rt.cfg.DataDir, "trust-shadow"), seed)
	if err != nil {
		log.Printf("[SWARM] InitSwarm: trust shadow unavailable: %v", err)
		trustShadow = nil
	} else if trustShadow != nil {
		cfg.OnAccepted = trustShadow.Observe
		log.Printf("[SWARM] InitSwarm: trust shadow wired (observe)")
	}

	node, err := swarm.New(cfg)
	if err != nil {
		log.Printf("[SWARM] InitSwarm: ERROR swarm.New: %v", err)
		return nil, err
	}
	log.Printf("[SWARM] InitSwarm: swarm.New ok")

	tport := meshswarm.New(localID)
	if err := swarm.Wire(node, tport); err != nil {
		log.Printf("[SWARM] InitSwarm: ERROR swarm.Wire: %v", err)
		return nil, err
	}
	log.Printf("[SWARM] InitSwarm: swarm.Wire ok")

	roleTable, err := NewRoleTable(node, string(rt.identity.NodeID))
	if err != nil {
		log.Printf("[SWARM] InitSwarm: ERROR NewRoleTable: %v", err)
		return nil, err
	}
	// The live directory answers handler adverts from this table, the records
	// routing picks among (ladlive.go SetHandlerAdverts).
	if rt.liveDirRaw != nil {
		rt.liveDirRaw.SetHandlerAdverts(roleTable)
	}
	log.Printf("[SWARM] InitSwarm: RoleTable subscribed to fleet.peer")
	addrTable, err := NewAddressTable(node)
	if err != nil {
		log.Printf("[SWARM] InitSwarm: ERROR NewAddressTable: %v", err)
		return nil, err
	}
	log.Printf("[SWARM] InitSwarm: AddressTable subscribed to fleet.peer")

	// Directory push: each directory record this node authors goes out on
	// gossip.DirectoryTopic along swarm's eager tree as the Synchronizer
	// applies it, and the records peers broadcast there apply through the
	// cache's ACL. It is the directory's only push, so a swarm node that
	// cannot broadcast refuses InitSwarm.
	if rt.syncer != nil && rt.cache != nil {
		dn, ok := node.(gossip.DirectoryNode)
		if !ok {
			return nil, fmt.Errorf("swarm node %T cannot broadcast %s", node, gossip.DirectoryTopic)
		}
		push, err := gossip.NewDirectoryPush(dn, rt.cache)
		if err != nil {
			return nil, err
		}
		rt.syncer.SetDirectoryPush(push)
		log.Printf("[SWARM] InitSwarm: directory push subscribed to %s", gossip.DirectoryTopic)
	}

	publisher := NewPeerPublisher(node, rt, reg)
	log.Printf("[SWARM] InitSwarm: PeerPublisher constructed (registry=%v)", reg != nil)

	// Stamp the region tag onto every PeerRecord we publish, independent of
	// whether PublishRPCHandlersToLAD ever runs. Thin gateways skip that
	// call, so without this the region tag stays empty on their records and
	// every receiver's role-affinity sameRegion tier is silently disabled
	// against them — same-region peer pairs never get the +1 K bump that
	// keeps an intra-region session warm.
	if rt.cfg.Platform != nil {
		publisher.SetRegion(rt.cfg.Platform.Region())
	}
	// The service name rides every PeerRecord from boot for the same
	// reason: MeshDBTransport reads a peer's service from it to list the
	// peer as a cluster member and to seat its Raft streams, and a node
	// that never calls PublishRPCHandlersToLAD would otherwise name none.
	if rt.cfg.ServiceName != "" {
		publisher.SetServiceName(rt.cfg.ServiceName)
	}

	rt.swarm = &SwarmIntegration{
		Node:         node,
		Publisher:    publisher,
		RoleTable:    roleTable,
		AddressTable: addrTable,
		Transport:    tport,
		trustGate:    trustGate,
		trustShadow:  trustShadow,
	}

	// Wire the AddressTable -> ConnectionManager wake hook. When a
	// PeerRecord delivers a Tier-0 (6PN ULA noise-UDP) address,
	// AddressTable invokes this callback which signals the upgrade
	// walker. Without this signal the walker waits up to its 30s
	// ticker to discover the new address — a same-origin peer stuck on
	// WebSocket can sit on Grade C for half a minute after the 6PN
	// endpoint actually arrives via gossip. SignalWalkerWake is non-
	// blocking and goroutine-safe so it satisfies the AddressTable's
	// onRecord contract (cannot stall the swarm subscriber dispatcher).
	//
	// ConnectionManager is allocated before InitSwarm (see runtime.go
	// "SYNCHRONOUSLY allocate ConnectionManager BEFORE bootstrap"), so
	// rt.connMgr is always non-nil here. Belt-and-braces nil check
	// guards future refactors that might break that ordering.
	if rt.connMgr != nil {
		addrTable.SetWakeCallback(rt.connMgr.SignalWalkerWake)
		log.Printf("[SWARM] InitSwarm: AddressTable wake hook wired -> ConnectionManager.SignalWalkerWake")
	}

	// Wire the observer-tombstone gate. swarm asks it on every observer
	// attestation, inbound and local, before the attestation counts toward
	// the K-of-N quorum, and again for each attestation it holds when it
	// counts one, handing it each attestation's subject. It is
	// TrustPolicy.AuthorizeObserver over the anchor public keys the
	// configuration lists (anchorObserverPolicy; SetAnchorPublicKeys replaces
	// them from a reloaded document): the observer's NodeID must derive from
	// the attestation's Sig-verified key, it must not be the subject, and its
	// fleet.peer record, as RoleTable holds it, must carry an endorsement a
	// listed anchor key signed over that NodeID, key and the record's
	// IssuedAt; one node per anchor key is admitted, the one whose
	// endorsement is the freshest, so the quorum counts distinct anchor keys.
	// A record dated more than directory.MaxIssuedAtSkew past this node's
	// clock is refused by RoleTable and counted for nothing by the policy.
	// The anchor role a peer advertises on its own record is not read: any
	// peer can advertise it, and with it any peer could mint attestations and
	// evict a live node.
	observers := anchorObserverPolicy(rt.cfg, roleTable)
	rt.swarm.observers = observers
	node.SetObserverRoleCheck(observerCheck(observers))
	log.Printf("[SWARM] InitSwarm: observer-tombstone gate wired (anchor-key endorsement on fleet.peer)")

	// Plumb the anchor role into the swarm Node's role enum.
	//
	// There are TWO notions of "role" and this call is what connects them. The
	// STRING role ("anchor") is advertised in the PeerRecord by PeerPublisher
	// and is what RoleTable/topology display. The swarm Node's Role ENUM
	// (RoleLeaf..RoleAnchor) is what SelfRole() returns, and this is its only
	// setter — without it SelfRole() answers RoleLeaf, the zero value, on every
	// node.
	//
	// Every observer-tombstone emit path gates on SelfRole() == RoleAnchor: the
	// zombie-session sweep (peer_connections.shouldEmitObserverTombstone) and
	// the directory cache's liveness sweep below. With the enum unset both
	// return before publishing, so no node emits an observer attestation and
	// the K-of-N quorum cannot fire however completely the rest of it is
	// wired. That gate, not session-blindness in the sweeps, is what keeps
	// departed nodes resident.
	//
	// isAnchorCapable() is the same predicate that makes PeerPublisher advertise
	// the "anchor" string role, so the enum and the advertised role agree by
	// construction.
	if rt.isAnchorCapable() {
		if err := node.SetRole(swarm.RoleAnchor); err != nil {
			log.Printf("[SWARM] InitSwarm: SetRole(anchor) failed: %v", err)
		} else {
			log.Printf("[SWARM] InitSwarm: swarm Node role set to ANCHOR (observer attestation enabled)")
		}
	}

	// Wire the LAD liveness sweep to attest, so a node that dies abruptly is
	// forgotten by the whole mesh rather than by one node at a time.
	//
	// PublishObserverTombstone's other caller is
	// ConnectionManager.sweepZombieSessions (through emitPeerTombstone), which
	// reaps dead SESSIONS. A node that vanishes without ever holding a session
	// here — every machine replaced by a deploy — is invisible to that sweep:
	// nothing to sweep, so nothing attested. The directory cache's liveness
	// sweep (DirectoryCache.EvictExpired, after lad's GossipLivenessTimeout of
	// 16 minutes) is the one place that DOES see it, and its verdict is
	// local-only: emitTombstone stores it as "liveness-local", which is not
	// gossiped, so without this wiring any peer whose own sweep has not fired
	// gossips the record back to the node that just evicted it.
	//
	// This is what joins the sweep that sees the departure to the attestation
	// that propagates it.
	//
	// Safety is the quorum's job, not ours: this publishes ONE witness. It
	// becomes a propagating death only once K distinct anchor keys reach the
	// same verdict within swarm's corroboration window, so a node that merely
	// blips cannot be evicted by whichever peer noticed first. The callback
	// publishes only while this node's swarm role is anchor (SelfRole, set
	// above from isAnchorCapable): every receiver's observer gate
	// (observerCheck, wired above) refuses an attestation from a node no
	// listed anchor key endorses, so any other node's would be wire noise.
	//
	// Deliberately NOT reusing ConnectionManager.shouldEmitObserverTombstone:
	// its LastGossipSeen check is the right gate for the session sweep, but the
	// liveness sweep deletes that entry (DeleteGossipSeen) before it reports,
	// so the check would read zero and refuse every attestation. Crossing the
	// 16-minute liveness timeout IS the evidence here, and it clears that
	// gate's observerSilenceThreshold of 60 seconds by 16x.
	if rt.cache != nil {
		rt.cache.SetOnLivenessEvict(func(nodeID string) {
			if nodeID == "" || nodeID == string(rt.identity.NodeID) {
				return
			}
			if node.SelfRole() != swarm.RoleAnchor {
				return
			}
			if err := node.PublishObserverTombstone(topicFleetPeer, swarm.NodeID(nodeID)); err != nil {
				log.Printf("[SWARM] observer attestation for %s failed: %v", truncID(nodeID), err)
				return
			}
			log.Printf("[SWARM] LIVENESS-ATTEST node=%s (one witness; needs K=%d anchors to propagate)",
				truncID(nodeID), swarm.DefaultObserverQuorum)
		})
		log.Printf("[SWARM] InitSwarm: LAD liveness sweep wired -> observer attestation (anchor-only)")
	}

	// LAD reach bridge — translate every inbound swarm PeerRecord into a
	// lad.Record{Topic:TopicReach} so the LAD-fronted topology, members
	// counter, and gossip-liveness monitor see live data. Nothing writes the
	// gossip-driven LAD reach side while readers (snap.Reach,
	// cache.MemberCount) remain; this bridge closes that gap without adding a
	// second publisher.
	//
	// Uses DirectoryCache.ApplyLocal to bypass the
	// signedTopicACL — the swarm record's signature is in swarm's
	// canonical scheme (sig.go signableBytes), not lad's, so
	// lad.VerifyRecord cannot speak it. The swarm engine has already
	// verified the signature in plumtrees.go before delivery here, so
	// bypassing the lad ACL on this in-process path is safe.
	if rt.cache != nil {
		bridgeReachFromSwarm(rt, node, rt.cache)
		log.Printf("[SWARM] InitSwarm: swarm->LAD reach bridge wired")
	} else {
		log.Printf("[SWARM] InitSwarm: WARNING rt.cache nil — LAD reach bridge NOT wired (lad_members will stay 0)")
	}
	// All long-running calls below MUST bind to the process-lifetime
	// rt.Context(). The SessionHook closure can fire from any goroutine
	// for the lifetime of the runtime; the node.Start + publisher.run
	// goroutines run until rt.cancel. A caller-scoped ctx (e.g. a request
	// handler's) would silently break the hook and tear down the engines
	// the moment the caller returned — which is why InitSwarm does not
	// accept one.
	rtCtx := rt.Context()

	tport.OnStreamReopened(func(peerID swarm.NodeID) { node.ProbePeer(peerID) })

	// Event-driven convergence once a peer's swarm stream is in place, on both
	// ends of the session: a full-topic Merkle anti-entropy probe at the peer, so
	// the two catch up in one round-trip per topic instead of waiting for the
	// engine's periodic pick (60 s by default), and a fresh publish of this node's
	// own record, which the engine pushes eagerly to the peer. The publish is what
	// carries this node's record past the peer: a record the peer takes eagerly it
	// passes on to its other peers, and one it pulls by repair it applies without
	// passing on. The stream, not the session hook, starts both, because the end
	// claiming the stream (the higher NodeID, RegisterPeer) binds it after the hook
	// has returned, and a frame sent before then finds no stream.
	tport.OnStreamAttached(func(peerID swarm.NodeID) {
		node.ProbePeer(peerID)
		publisher.PublishNow()
	})

	if rt.connMgr != nil {
		log.Printf("[SWARM] InitSwarm: installing SessionHook on ConnectionManager")
		// AddSessionHook, not the single SetSessionHook slot, so another
		// per-peer stream binder subscribing later cannot displace swarm.
		// The subscription is never removed: the rt.swarm guard above runs
		// this once per Runtime, and the manager and transport share the
		// Runtime's lifetime.
		_ = rt.connMgr.AddSessionHook(func(nodeID string, session aether.Session, joined bool) {
			peerID := swarm.NodeID(nodeID)
			log.Printf("[SWARM] SessionHook fired peer=%s joined=%v", truncID(nodeID), joined)
			if joined {
				if err := tport.RegisterPeer(rtCtx, peerID, session); err != nil {
					log.Printf("[SWARM] SessionHook: RegisterPeer FAILED peer=%s: %v", truncID(nodeID), err)
					return
				}
				log.Printf("[SWARM] SessionHook: RegisterPeer ok peer=%s", truncID(nodeID))
				// The join's probe and republish start once the swarm stream
				// is in place (OnStreamAttached above).
				//
				// Direct-path route advertisement. Without this, the route
				// engine subscribes to fleet.route advertisements but
				// never receives any — every peer sits in AddressTable +
				// RoleTable but route_paths stays empty and RPC forwarding
				// falls back to LAD-latency instead of role-based dispatch.
				// Withdraw mirrors on session leave.
				if ri := rt.route.Load(); ri != nil && ri.Router != nil {
					// With no hops only the publish can fail, and the router counts it.
					_ = ri.Router.Advertise(route.NodeID(nodeID), nil, "")
				}
				log.Printf("[SWARM] SessionHook: RouteAdvertise ok peer=%s", truncID(nodeID))
				return
			}
			tport.UnregisterPeer(peerID)
			if ri := rt.route.Load(); ri != nil && ri.Router != nil {
				// Withdraw removes the path locally first; only its publish can fail.
				_ = ri.Router.Withdraw(route.NodeID(nodeID), "")
			}
			log.Printf("[SWARM] SessionHook: UnregisterPeer + RouteWithdraw ok peer=%s", truncID(nodeID))
		})
	} else {
		log.Printf("[SWARM] InitSwarm: WARNING connMgr nil — SessionHook NOT installed")
	}

	// swarm.Node engine: register with rt.wg so Shutdown's
	// rt.wg.Wait() blocks until the engine drains. node.Start blocks
	// on rtCtx; cancelling rt.ctx unblocks it.
	rt.Go("swarm.node.start", func() {
		log.Printf("[SWARM] InitSwarm: starting swarm.Node engine goroutine")
		_ = node.Start(rtCtx)
		log.Printf("[SWARM] InitSwarm: swarm.Node engine exited")
	})

	// PeerPublisher run-loop is started by publisher.Start as its own
	// goroutine that selects on ctx.Done / stopCh. Wrap publisher.Start
	// in a wg-aware goroutine wrapper so the publisher's lifecycle is
	// also covered by Shutdown's wg.Wait — the run-loop will exit
	// either when rt.cancel fires or Publisher.Stop closes stopCh.
	rt.Go("swarm.peer_publisher.run", func() {
		log.Printf("[SWARM] InitSwarm: starting PeerPublisher run-loop")
		publisher.run(rtCtx)
		log.Printf("[SWARM] InitSwarm: PeerPublisher run-loop exited")
	})
	publisher.PublishNow()

	// RoleTable staleness sweep — the ONLY thing that can retire a ghost.
	//
	// A RoleTable entry has exactly one removal path: an inbound tombstone on
	// fleet.peer (RoleTable.onRecord). No TTL, no expiry. So an entry dies only
	// by the node's own graceful tombstone — never emitted when a deploy destroys
	// the machine — or by an observer tombstone, whose other publisher is
	// sweepZombieSessions, a sweep over dead SESSIONS that is structurally
	// blind to a peer this process never held a session with. A machine
	// replaced by a deploy falls in that gap, and its entry would otherwise
	// outlive it while the LAD directory (which HAS a TTL) drops it.
	//
	// This sweep is the missing witness. It observes the corpses the session
	// sweep cannot see and attests to them; the K-of-N quorum turns K
	// independent anchor observations into the propagating tombstone that
	// RoleTable.onRecord already knows how to apply.
	//
	// Anchor-only because SetObserverRoleCheck drops any attestation from a
	// non-anchor — a non-anchor publishing here would be pure wire noise.
	rt.Go("swarm.role_table.liveness_sweep", func() {
		sweepStaleRolesUntil(rtCtx, rt, node, roleTable)
	})

	// Arm leaderless role takeover if Config.RoleTakeover is set (default off). Subscribes to
	// swarm topics, so it must run after the node is wired; non-fatal on failure.
	rt.armRoleTakeover()

	log.Printf("[SWARM] InitSwarm: integration ready")
	return rt.swarm, nil
}

// roleStaleThreshold is how long a peer's PeerRecord may go un-refreshed
// before it is pruned from a node's local RoleTable.
//
// PeerPublisher republishes every 5 minutes, so 16 minutes is THREE
// consecutive missed republishes — a peer that is merely slow, briefly
// partitioned, or mid-restart re-publishes long before it trips. It also
// matches ledger's GossipLivenessTimeout, so both directories age peers out on
// the same clock rather than racing to different verdicts.
//
// Erring long is deliberate and asymmetric: a late prune costs one stale row in
// a topology view for a few minutes, while an early one drops a live peer from
// the local view (self-healing on its next publish, but still churn). Only the
// first failure is acceptable, so the threshold is generous.
const roleStaleThreshold = 16 * time.Minute

// roleSweepInterval is the cadence of the staleness prune — a cheap map scan
// over a fleet-sized table, so a tight interval costs nothing and keeps the
// local view within one interval of the real fleet.
const roleSweepInterval = 60 * time.Second

// sweepStaleRolesUntil prunes stale peers from this node's local RoleTable until
// ctx is cancelled. The RoleTable is a local projection of gossiped
// PeerRecords, so a stale-entry delete propagates nothing and cannot suppress a
// live peer's re-announcement — a live peer's next PeerRecord simply re-adds it.
// That is why a plain local prune is correct here where a propagating liveness
// tombstone was not: there is no shared record to poison.
func sweepStaleRolesUntil(ctx context.Context, rt *Runtime, node swarm.Node, roleTable *RoleTable) {
	ticker := time.NewTicker(roleSweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Prune this node's own stale RoleTable entries. EVERY node, no role
			// gate. The table is a local projection of gossiped PeerRecords, so
			// deleting a stale entry is always safe — it propagates nothing, and
			// a live peer's next PeerRecord (published every 5 min) re-adds it.
			// This converges machines[] to the real fleet independent of
			// topology, anchor count, or cross-node quorum: the property the
			// observer-tombstone path could not guarantee because its
			// synthesised tombstone is consumer-local and its attestations do
			// not reliably flood a partial mesh.
			if pruned := roleTable.PruneStale(time.Now().Add(-roleStaleThreshold)); pruned > 0 {
				log.Printf("[SWARM] ROLE-PRUNE removed %d stale peers from local view", pruned)
			}
		}
	}
}

// Swarm returns the current SwarmIntegration (or nil if InitSwarm has
// not yet been called).
func (rt *Runtime) Swarm() *SwarmIntegration {
	return rt.swarm
}

// peerRecordMaxBytes bounds one node's fleet.peer record, read by InitSwarm for
// swarm.Config.MaxRecordBytes.
const peerRecordMaxBytes = 64 << 10

// LookupRoleViaSwarm is the migration helper for mesh_session_finder and
// other callers that still use `rt.cache.Roles(ctx, "", query)`. It
// returns a trimmed view (NodeID + MaxGrade) sourced from the swarm
// RoleTable, or nil if InitSwarm has not yet been called — callers should
// fall through to the `rt.cache.Roles` path in that case.
func (rt *Runtime) LookupRoleViaSwarm(role, handler string) []lookupRoleResult {
	if rt.swarm == nil || rt.swarm.RoleTable == nil {
		return nil
	}
	records := rt.swarm.RoleTable.Lookup(role, handler)
	out := make([]lookupRoleResult, len(records))
	for i, r := range records {
		out[i] = lookupRoleResult{
			NodeID:   r.NodeID,
			MaxGrade: r.MaxGrade,
		}
	}
	return out
}

// lookupRoleResult is the trimmed view returned by LookupRoleViaSwarm.
// It contains exactly the fields used by callers (NodeID + MaxGrade) to
// avoid leaking lad-package types into new code paths.
type lookupRoleResult struct {
	NodeID   string
	MaxGrade int
}

// AdvertiseLocalAddress is called by the transport listener wiring once
// per local listener to inform PeerPublisher of a dialable address.
// Accumulates into the publisher's address set (de-duplicating by the
// {transport, host, port} tuple) so multiple listeners — noise-UDP,
// /mesh/ws WebSocket, HTTPS — all reach peers in a single PeerRecord.
//
// scope is "public" or "private" — peers use it to pick same-fabric
// private addresses over public ones when origin prefixes match. Empty
// scope is treated as "public" by receivers.
//
// SetAddresses on the publisher REPLACES the slice, so we read the
// current set, append+dedup, and write it back. Each call publishes
// immediately via PeerPublisher.PublishNow; rapid back-to-back
// listener wiring coalesces into a single broadcast.
func (s *SwarmIntegration) AdvertiseLocalAddress(transport swarmpb.Address_Transport, host string, port uint32, sni, scope string) {
	if s == nil || s.Publisher == nil {
		return
	}
	if host == "" || port == 0 || transport == swarmpb.Address_UNKNOWN {
		log.Printf("[SWARM] AdvertiseLocalAddress: skip transport=%v host=%q port=%d (incomplete)", transport, host, port)
		return
	}
	existing := s.Publisher.Addresses()
	for _, a := range existing {
		if a == nil {
			continue
		}
		if a.Transport == transport && a.Host == host && a.Port == port {
			// Same address already advertised — nothing to do.
			return
		}
	}
	merged := make([]*swarmpb.Address, 0, len(existing)+1)
	merged = append(merged, existing...)
	merged = append(merged, &swarmpb.Address{
		Transport: transport,
		Host:      host,
		Port:      port,
		Sni:       sni,
		Scope:     scope,
	})
	s.Publisher.SetAddresses(merged)
	log.Printf("[SWARM] AdvertiseLocalAddress: transport=%v host=%s port=%d sni=%q scope=%q (total=%d)",
		transport, host, port, sni, scope, len(merged))
}

// advertiseSwarmListeners populates the swarm PeerRecord's Addresses
// field with the listener endpoints this node accepts on. Without this
// every published PeerRecord carries addrs=0 and peers can only reach
// us via the same gossip channel they're already on — there is no
// Grade-A noise-UDP upgrade path because we never told them where the
// UDP listener is.
//
// Advertised on every PublishRPCHandlersToLAD call so the address set
// always reflects current config; the publisher dedups by
// {transport, host, port} so calling repeatedly is safe.
//
// What gets advertised:
// - noise-UDP @ VL1UDPPort on cfg.PublicDomain (scope=public) —
// the Grade-A target for cross-fabric / cross-origin peers
// - noise-UDP @ VL1UDPPort on discoverPrivateIP's address and on
// the platform private IP when the platform exposes one
// (scope=private) — same-origin peers
// prefer this entry, skipping the public LB and routing direct
// over the private fabric (Fly 6PN, GCP VPC, etc.). Uses the SAME
// listener socket as the public entry — single UDP port, two
// advertised endpoints.
// - WebSocket @ 443 on cfg.PublicDomain — the WSS endpoint Fly's
// edge serves at /mesh/ws (peers that can't reach UDP)
// - HTTP @ 443 on cfg.PublicDomain — the /mesh/vl1 bootstrap entry
// so a brand-new peer that doesn't yet hold our record can still
// reach us via the public hostname
func (rt *Runtime) advertiseSwarmListeners(si *SwarmIntegration) {
	if si == nil || si.Publisher == nil {
		return
	}
	publicHost := rt.cfg.PublicDomain
	if publicHost == "" && rt.publicIP != "" {
		// PublicDomain missing — fall back to the STUN-discovered IP.
		// Edge-served listeners (WSS/HTTPS) still need a DNS name to
		// pass TLS validation, so they stay un-advertised in this
		// degraded mode; only the noise-UDP listener is dialable by IP.
		publicHost = rt.publicIP
	}
	if publicHost == "" {
		// Having no public hostname is not a reason to advertise nothing: a
		// node reachable over its private fabric that publishes ZERO
		// candidates is unreachable to peers that could otherwise dial it
		// directly. So skip only the entries that
		// genuinely need a public name, and keep publishing the private-fabric
		// and interface-derived candidates. This is a normal steady state for a
		// private-only node, not a transient condition a later publish will
		// resolve.
		log.Printf("[SWARM] advertiseSwarmListeners: no public hostname/IP — advertising private and interface-derived candidates only (private-only node, steady state)")
	}

	// The port the VL1 listener bound (VL1UDPPort), so an ephemeral UDPPort 0
	// is advertised as the port the OS chose; 0 means no listener is bound.
	udpPort := rt.VL1UDPPort()
	if udpPort > 0 {
		if publicHost != "" {
			si.AdvertiseLocalAddress(swarmpb.Address_NOISE, publicHost, uint32(udpPort), "", "public")
		}
		// Same-fabric private endpoint: same UDP port, private IP. On
		// Fly this is the 6PN ULA (fdaa:<org>:<net>:…). Receivers that
		// see Scope:"private" and an origin-matching prefix dial the
		// private host instead of the public one — direct noise-UDP
		// over the private fabric, bypassing the anycast LB.
		//
		// The address is discoverPrivateIP's, the one the bootstrap headers
		// and the cross-origin forwarder read, so Config.PrivateIP and the
		// filtered discovery tiers reach the advert too. The platform's own
		// answer is advertised beside it, because Config.PrivateIP takes
		// precedence in discoverPrivateIP and a containerised runtime hides
		// the NICs advertiseLocalInterfaces would otherwise find the
		// platform address on; an equal host is one entry.
		if privIP := rt.discoverPrivateIP(); privIP != "" {
			si.AdvertiseLocalAddress(swarmpb.Address_NOISE, privIP, uint32(udpPort), "", "private")
		}
		if rt.cfg.Platform != nil {
			if platformIP := rt.cfg.Platform.PrivateIP(); platformIP != "" {
				si.AdvertiseLocalAddress(swarmpb.Address_NOISE, platformIP, uint32(udpPort), "", "private")
			}
		}
		// Multi-NIC enumeration: the private entry above is one
		// address; a host with multiple NICs (dual VPNs, multiple 6PN
		// families, private LAN plus Fly 6PN, etc.) has more dial
		// targets that same-origin peers may need. AdvertiseLocalAddress
		// dedups by {transport, host, port} so the calls here are
		// safe to interleave with the explicit public/private entries
		// above. Scope is inferred per-address via scopeForHost.
		rt.advertiseLocalInterfaces(si, udpPort)
	}

	// The WebSocket path and the TLS bootstrap (an HTTPS request upgraded
	// into a mesh session) ride the Fly edge at 443 with the public domain
	// as SNI. Same {host, port} for both — different transport enum so
	// dialers can pick the right path. Skip when we only have an IP (no DNS
	// name → TLS validation would fail).
	if rt.cfg.PublicDomain != "" {
		si.AdvertiseLocalAddress(swarmpb.Address_WS, rt.cfg.PublicDomain, 443, rt.cfg.PublicDomain, "public")
		si.AdvertiseLocalAddress(swarmpb.Address_TLS, rt.cfg.PublicDomain, 443, rt.cfg.PublicDomain, "public")
	}
}

// installSwarmGradeUpgradeHook subscribes the swarm publisher to
// ConnectionScaler events so a local grade promotion (e.g. peer
// upgraded from WS → noise-UDP) re-publishes our PeerRecord with the
// new MaxGrade immediately. Without this, we'd advertise stale grades
// for up to the publisher's 5-minute TTL refresh — peers can't tell
// when we become reachable at a better grade.
//
// MaxGrade reflects the BEST grade across all our active peer
// connections (BestActiveGrade), not just the one that just
// transitioned. Idempotent: scaler.AddEventSubscriber appends, so
// callers must guard against double-install. We track installation
// on Runtime so PublishRPCHandlersToLAD can be invoked repeatedly
// (e.g. on role changes) without piling subscribers.
func (rt *Runtime) installSwarmGradeUpgradeHook(si *SwarmIntegration) {
	if si == nil || si.Publisher == nil || rt.connMgr == nil || rt.connMgr.scaler == nil {
		return
	}
	rt.swarmGradeHookMu.Lock()
	if rt.swarmGradeHookInstalled {
		rt.swarmGradeHookMu.Unlock()
		return
	}
	rt.swarmGradeHookInstalled = true
	rt.swarmGradeHookMu.Unlock()

	publisher := si.Publisher
	connMgr := rt.connMgr
	var lastGrade = GradeF
	var lastMu sync.Mutex
	rt.connMgr.scaler.AddEventSubscriber(func(_ ConnectionEvent) {
		best := connMgr.BestActiveGrade()
		lastMu.Lock()
		changed := best != lastGrade
		if changed {
			lastGrade = best
		}
		lastMu.Unlock()
		if !changed {
			return
		}
		publisher.SetMaxGrade(swarmGradeFromInternal(best))
		log.Printf("[SWARM] grade-upgrade hook: MaxGrade=%v republished", best)
	})
	log.Printf("[SWARM] installSwarmGradeUpgradeHook: subscribed to ConnectionScaler events")
}
