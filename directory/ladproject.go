/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

// Projection helpers for the LAD adapter (ladlive.go): the LAD-record ->
// ports.Record mapping, the topic and watermark domains, and the reach-layer
// transport naming. They sit in their own file to keep both files under the
// 500-line limit.
package directory

import (
	"encoding/json"
	"strings"

	aether "github.com/ORBTR/aether"
	lad "github.com/bbmumford/ledger"
	"github.com/bbmumford/loom/ports"
)

// ladProjectedTopics are the topics the LAD DirectoryCache actually keeps in
// its typed directory view.
//
// 🛑 `keyops` and `quorum` are DELIBERATELY ABSENT, and their absence is a
// measured fact about LAD, not an oversight here. LAD declares both as topic
// constants (`lad.TopicKeyOps`, `lad.TopicQuorum`) — but `applyCore`'s switch
// ends in `default: // ignore other topics for directory view`, so records on
// those topics are never stored, and `ChangesSinceHLC` has no branch for them,
// so it returns an empty slice and a nil error.
//
// ⇒ Querying them through this adapter cannot distinguish "no key rotations
// have happened" from "I cannot see key rotations at all", and the first
// reading is the dangerous one for a security consumer. RecordsByTopic returns
// ErrTopicNotProjected instead; typed KeyOps/Quorum projections must be fed
// from swarm, which does carry these records.
var ladProjectedTopics = []lad.Topic{
	lad.TopicMember, lad.TopicRole, lad.TopicReach, lad.TopicLatency,
}

// ladDeclaredButUnprojected are topics LAD names but does not retain — the
// set RecordsByTopic must refuse rather than answer emptily.
var ladDeclaredButUnprojected = map[lad.Topic]bool{
	lad.TopicKeyOps: true,
	lad.TopicQuorum: true,
}

// ladTopicsFor maps a port topic onto the LAD topics that carry it. The loom
// fleet.peer topic is the member/role/reach trio; every other name is taken
// as a LAD topic directly.
func ladTopicsFor(t ports.Topic) []lad.Topic {
	if t == FleetPeerTopic {
		return []lad.Topic{lad.TopicMember, lad.TopicRole, lad.TopicReach}
	}
	if strings.HasPrefix(string(t), LatencyTopicPrefix) {
		return []lad.Topic{lad.TopicLatency}
	}
	for _, lt := range ladProjectedTopics {
		if string(lt) == string(t) {
			return []lad.Topic{lt}
		}
	}
	return nil
}

// ladToPortRecord projects one LAD record into the port envelope.
//
// 🛑 THIS FUNCTION COPIES BYTES VERBATIM AND THAT IS NOT ENOUGH TO PRESERVE
// PROVENANCE — its INPUT has already lost it. "The projection never re-encodes
// or re-signs" is true of this code and false of the pipeline.
//
// The ledger's only bulk read, ChangesSinceHLC, synthesises records from the
// typed store — `body, _ := json.Marshal(r)` — and constructs lad.Record{Topic,
// Partition, NodeID, Seq, Body, Timestamp} with no Signature and no
// AuthorPubKey field at all. So through this adapter:
//
//   - Signature and AuthorPubKey are empty: the author's signature never
//     reaches ports.Record.
//   - Body is a RE-MARSHAL of the typed struct, not the author's wire bytes. It
//     can have the same length as those bytes with different content, so a
//     length check passes where an equality check fails.
//   - c.GetLastReachBody is the ONLY cache API that returns the received
//     bytes, which is why that call site cannot be replaced by RecordsByTopic.
//
// ⇒ ports.Record's provenance invariant holds for SWARM-fed directories and is
// STRUCTURALLY UNAVAILABLE for LAD-fed ones. Do not verify a signature on a
// record that came through here, and do not treat a LAD Fingerprint as
// signature-covering — fingerprintRecords hashes sha256(Signature), which is
// sha256("") for every record on this path. Pinned by
// TestLADReadPathCarriesNoAuthorSignature.
func ladToPortRecord(r lad.Record) ports.Record { return r2p(r) }

func r2p(r lad.Record) ports.Record {
	topic := ports.Topic(r.Topic)
	key := ""
	switch r.Topic {
	case lad.TopicMember:
		topic, key = FleetPeerTopic, ladKeyMember
	case lad.TopicRole:
		topic, key = FleetPeerTopic, ladKeyRole
	case lad.TopicReach:
		topic, key = FleetPeerTopic, ladKeyReach
	case lad.TopicLatency:
		// One record per observed peer; the observer owns the slot and the
		// observed node is the key.
		topic = LatencyTopic(ports.NodeID(r.NodeID))
		key = latencyPeerOf(r)
	}
	out := ports.Record{
		Topic:           topic,
		NodeID:          ports.NodeID(r.NodeID),
		Key:             key,
		HLC:             ports.HLC(r.HLCTimestamp),
		Lamport:         r.LamportClock,
		Tombstone:       r.Tombstone,
		TombstoneReason: r.TombstoneReason,
		Body:            append([]byte(nil), r.Body...),
		AuthorPubKey:    append([]byte(nil), r.AuthorPubKey...),
		Signature:       append([]byte(nil), r.Signature...),
		BlobCID:         r.BlobCID,
	}
	if !r.ExpiresAt.IsZero() {
		out.ExpiresAtUnixMs = r.ExpiresAt.UnixMilli()
	}
	return out
}

// latencyPeerOf reads the observed node out of a latency body so each
// observation gets its own slot. An unreadable body yields the empty key,
// which collapses that observer's observations into one slot — visible as a
// record-count mismatch in parity rather than as silent loss.
func latencyPeerOf(r lad.Record) string {
	var lr lad.LatencyRecord
	if json.Unmarshal(r.Body, &lr) != nil {
		return ""
	}
	return lr.ToNode
}

// ladWatermark is the LAD-side ordering scalar: the record HLC when present,
// its timestamp in nanoseconds otherwise — matching ChangesSinceHLC's own
// comparison for typed topics.
func ladWatermark(r lad.Record) ports.Watermark {
	if r.HLCTimestamp != 0 {
		return ports.Watermark(r.HLCTimestamp)
	}
	if r.Timestamp.IsZero() {
		return 0
	}
	return ports.Watermark(r.Timestamp.UnixNano())
}

// reachPriority ranks a transport by its aether name; lower sorts first,
// matching both LADDirectory.Reach and SwarmDirectory.Reach, which each sort
// ascending: Noise, WebSocket, gRPC, then the TLS bootstrap. A name
// aether.ParseProtocol does not read, and a protocol neither directory ranks,
// takes 9 and sorts LAST, so an unrecognised address never outranks a known
// one.
//
// ⚠ The sibling node.transportPriority has the OPPOSITE polarity (noise=4,
// higher-is-better) and sorts with `>`. Same concept, same name shape, inverted
// scale, different package — do not carry an intuition from one to the other.
func reachPriority(proto string) int {
	switch aether.ParseProtocol(proto) {
	case aether.ProtoNoise:
		return 0
	case aether.ProtoWebSocket:
		return 1
	case aether.ProtoGRPC:
		return 2
	case aether.ProtoTLS:
		return 3
	default:
		return 9
	}
}

// attrServiceName reads a member's service name across BOTH conventions in
// this estate, camelCase first.
//
// 🛑 THE CAMELCASE KEY IS THE ONE THAT MATTERS. The swarm→LAD bridge — the
// producer for every mesh member — writes "serviceName" (node/lad_reach_bridge.go,
// alongside "region" and comma-joined "roles"). Reading only "service_name"
// yields an EMPTY service name for every record the bridge publishes.
//
// Snake_case is kept as a fallback because it is the documented convention
// for reach-published metadata (the reach module's config and the ledger
// module's record types) — both keys are genuinely in use by different
// producers, so preferring one and accepting the other is correct here, not
// defensive padding.
func attrServiceName(attrs map[string]string) string {
	if v := attrs["serviceName"]; v != "" {
		return v
	}
	return attrs["service_name"]
}

func splitAttrList(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
