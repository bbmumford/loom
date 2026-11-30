/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"reflect"
	"testing"
)

// TestTheSwarmTransportIsTheMeshswarmPackagesType pins MeshSwarmTransport as an
// alias of meshswarm.Transport: hosts that carry swarm frames over their own
// aether sessions import meshswarm without node's runtime, and node's runtime and
// those hosts must share one transport.
func TestTheSwarmTransportIsTheMeshswarmPackagesType(t *testing.T) {
	const want = "github.com/bbmumford/loom/meshswarm"
	if got := reflect.TypeOf(MeshSwarmTransport{}).PkgPath(); got != want {
		t.Fatalf("node's swarm transport is declared in %q; want the transport from %q", got, want)
	}
}
