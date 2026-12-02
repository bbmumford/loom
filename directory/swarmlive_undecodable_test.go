/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package directory

import (
	"context"
	"crypto/ed25519"
	"testing"

	"github.com/bbmumford/loom/ports"
)

// A record the projection cannot decode (a fleet.peer body that is not a
// PeerRecord, a latency body that is not a sample) is counted by Undecodable,
// apart from the gate's Checked and Rejected; a record it decodes is not.
func TestRecordsTheProjectionCannotDecodeAreCountedApart(t *testing.T) {
	ctx := context.Background()
	d := newTestDirectory(t, nil)
	bad := []ports.Record{
		{Topic: FleetPeerTopic, NodeID: "undecodable-peer", HLC: 1 << 16, Body: []byte{0xff, 0xff, 0xff}},
		{Topic: ports.Topic(LatencyTopicPrefix + "undecodable-peer"), NodeID: "undecodable-peer", HLC: 2 << 16, Body: []byte("{not json")},
	}
	for i, r := range bad {
		if err := d.Ingest(ctx, r); err != nil {
			t.Fatalf("Ingest bad[%d]: %v", i, err)
		}
		if got := d.Undecodable(); got != uint64(i+1) {
			t.Fatalf("after %d undecodable records Undecodable() = %d", i+1, got)
		}
	}
	pubA, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Ingest(ctx, peerRecord(t, "decodable-peer", pubA, 3<<16, []string{"auth"}, "auth-svc")); err != nil {
		t.Fatalf("Ingest a decodable peer record: %v", err)
	}
	if got := d.Undecodable(); got != uint64(len(bad)) {
		t.Fatalf("a decodable record moved Undecodable() to %d, want %d", got, len(bad))
	}
	if c, r := d.Checked(), d.Rejected(); c != 0 || r != 0 {
		t.Fatalf("Checked/Rejected = %d/%d with no policy, want 0/0: decode drops must stay out of the gate's counts", c, r)
	}
}
