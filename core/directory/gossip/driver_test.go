/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package gossip

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	sg "github.com/bbmumford/swarm/gossip"
	"github.com/bbmumford/swarm/netpolicy"
)

// manifestCapture records the manifest the snapshot driver encodes.
type manifestCapture struct {
	batchTestCodec
	got SnapshotManifest
}

func (m *manifestCapture) EncodeManifest(mf SnapshotManifest) ([]byte, error) {
	m.got = mf
	return []byte{1}, nil
}

// The manifest's shard count is the network policy's current
// SnapshotShardCount, and 3 with no policy wired.
func TestManifestShardCountFollowsThePolicyProfile(t *testing.T) {
	pol, err := netpolicy.New(netpolicy.TwoTierTable(), time.Now)
	if err != nil {
		t.Fatalf("netpolicy.New: %v", err)
	}
	want := uint8(pol.Current().Profile(time.Now()).SnapshotShardCount) //nolint:gosec // a table's shard count is small
	if want == 3 || want == 0 {
		t.Fatalf("the two-tier table's shard count %d cannot tell the policy from the default", want)
	}
	for _, tc := range []struct {
		name string
		pol  *netpolicy.Engine
		want uint8
	}{
		{"no policy", nil, 3},
		{"two-tier policy", pol, want},
	} {
		t.Run(tc.name, func(t *testing.T) {
			codec := &manifestCapture{}
			d := NewSnapshotDriver(codec, &countingStore{}, tc.pol)
			a, b := net.Pipe()
			defer func() { _ = a.Close() }()
			go func() { _, _ = io.Copy(io.Discard, b) }()
			if err := d.HandleManifestRequest(a); err != nil {
				t.Fatalf("HandleManifestRequest: %v", err)
			}
			_ = b.Close()
			if codec.got.ShardCount != tc.want {
				t.Fatalf("ShardCount = %d, want %d", codec.got.ShardCount, tc.want)
			}
		})
	}
}

// RegisterFrameKind refuses the magics the engine wires from its options and
// accepts G1, whose handler a consumer without a G1 store and codec supplies.
func TestRegisterFrameKind_RefusesTheBuiltIns(t *testing.T) {
	h := FrameHandlerFunc(func(context.Context, net.Conn, string) FrameAction { return FrameContinue })
	for _, m := range []uint16{sg.DigestBucketMagic, sg.ReconcileMagic, sg.SnapshotMagic} {
		if err := NewEngine().RegisterFrameKind(m, h); err == nil {
			t.Fatalf("built-in magic 0x%04X accepted", m)
		}
	}
	if err := NewEngine().RegisterFrameKind(sg.GossipMagic, h); err != nil {
		t.Fatalf("G1 refused: %v", err)
	}
}
