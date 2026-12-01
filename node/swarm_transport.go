/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"github.com/bbmumford/loom/meshswarm"
	"github.com/bbmumford/swarm"
)

// MeshSwarmTransport is the swarm-over-aether transport node's runtime wires
// (InitSwarm, the session hooks): meshswarm.Transport, under the name node's
// callers and hosts (their swarm wiring tests among them) build it by.
type MeshSwarmTransport = meshswarm.Transport

// ErrPeerNotRegistered is meshswarm.ErrPeerNotRegistered itself, so errors.Is
// matches a Send error by either name.
var ErrPeerNotRegistered = meshswarm.ErrPeerNotRegistered

// NewMeshSwarmTransport returns meshswarm.New(localID).
func NewMeshSwarmTransport(localID swarm.NodeID) *MeshSwarmTransport {
	return meshswarm.New(localID)
}
