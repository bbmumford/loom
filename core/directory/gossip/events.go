/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package gossip

import "time"

// GossipEventKind classifies an event the exchange driver emits. The values
// are local to one process (SubscribeEvents listeners), never on the wire.
type GossipEventKind int

const (
	// EventRecordApplied fires when the G1 handler applies at least one
	// record from a peer's exchange.
	EventRecordApplied GossipEventKind = iota

	// EventFrameError fires when a frame could not be read, decoded or
	// answered; Err carries the cause when one is known.
	EventFrameError

	// EventDigestBucketMismatch fires when a peer's GB bucket digest
	// disagreed with this node's. Records carries the number of diverging
	// buckets; the follow-up G1 reply to that peer serves just those.
	EventDigestBucketMismatch

	// EventReconcileStart fires when a G4 reconciliation round begins.
	EventReconcileStart

	// EventReconcileComplete fires when a G4 round ends; Records and
	// DurationMs describe it.
	EventReconcileComplete

	// EventReconcileDecodeFailure fires when the IBLT difference did not
	// decode, so the round moves to the next reconcile mode.
	EventReconcileDecodeFailure

	// EventSnapshotStart fires when a G6 snapshot fetch begins.
	EventSnapshotStart

	// EventSnapshotComplete fires when a G6 snapshot fetch ends; Records,
	// Bytes and DurationMs describe it.
	EventSnapshotComplete

	// EventSnapshotShardFailure fires when one shard of a snapshot could
	// not be fetched or decoded.
	EventSnapshotShardFailure
)

// GossipEvent is the payload for SubscribeEvents subscribers. Optional
// fields are populated when the producing handler has the data; consumers
// use zero-value detection to know what is available.
type GossipEvent struct {
	Kind       GossipEventKind
	PeerNodeID string
	Time       time.Time
	Topic      string // optional — populated by topic-aware events
	Bytes      int64  // optional — payload size
	Records    int    // optional — record count
	DurationMs int64  // optional — operation duration
	Err        string // optional — error description
}
