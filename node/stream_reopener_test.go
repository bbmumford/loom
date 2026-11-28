/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"reflect"
	"testing"
)

// TestGossipStreamsHoldTheStreamsPackagesReopener holds node's stream reopening to
// core/streams: the reopener the gossip loops keep per stream is the one type the
// swarm-over-aether adapter and BidiRPC share, so a package outside node can reopen a
// stream the same way without importing node.
func TestGossipStreamsHoldTheStreamsPackagesReopener(t *testing.T) {
	f, ok := reflect.TypeOf(gossipStreams{}).FieldByName("gossipReopener")
	if !ok {
		t.Fatal("gossipStreams has no gossipReopener")
	}
	if got, want := f.Type.PkgPath(), "github.com/bbmumford/loom/core/streams"; got != want {
		t.Fatalf("gossipStreams.gossipReopener is %s from %q, want the reopener from %q", f.Type, got, want)
	}
}
