/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package grade

import (
	"fmt"

	"github.com/ORBTR/aether"
)

// Grade represents the quality tier of a transport connection.
// Higher numeric value = better quality. Loom-specific — derived from
// aether.TransportCapabilities. Other Aether consumers define their own
// quality models.
type Grade int

const (
	GradeF Grade = 0 // No connection / disconnected
	GradeC Grade = 2 // WebSocket, TLS Bootstrap — TCP-based, proxy-compatible
	GradeB Grade = 3 // QUIC, gRPC — reliable with multiplexing
	GradeA Grade = 4 // Noise UDP — direct encrypted UDP, lowest latency
)

// GradeFromCapabilities derives a Grade from Aether transport capabilities.
func GradeFromCapabilities(caps aether.TransportCapabilities) Grade {
	if !caps.NativeReliability && caps.NativeEncryption {
		return GradeA // Noise-UDP: unreliable but encrypted
	}
	if caps.NativeMux {
		return GradeB // QUIC/gRPC: reliable + native mux
	}
	if caps.NativeReliability {
		return GradeC // WebSocket/TCP: reliable only
	}
	return GradeF
}

// SessionGrade returns the Grade for any Aether session based on its transport capabilities.
// This is the clean consumer pattern — derive Grade from what the session can do.
func SessionGrade(session aether.Session) Grade {
	return GradeFromCapabilities(session.Protocol().Capabilities())
}

// ProtocolGrade returns the Grade for an Aether protocol.
func ProtocolGrade(proto aether.Protocol) Grade {
	return GradeFromCapabilities(proto.Capabilities())
}

func (g Grade) String() string {
	switch g {
	case GradeA:
		return "A"
	case GradeB:
		return "B"
	case GradeC:
		return "C"
	case GradeF:
		return "F"
	default:
		return fmt.Sprintf("?(%d)", g)
	}
}

func (g Grade) Weight() float64 {
	switch g {
	case GradeA:
		return 1.0
	case GradeB:
		return 1.2
	case GradeC:
		return 1.5
	default:
		return 2.0
	}
}

// Grade carries no RTT or timeout helpers. Those live in:
//
//   - quality.RouteClass for expected-RTT bands (same-region /
//     cross-region / inter-continental). Classifying paths by physical
//     distance rather than transport tier keeps a healthy cross-region
//     noise-udp path from being permanently demoted just for having
//     >30 ms RTT.
//   - aether.KeepalivePlanFor(session), which node's keepalive loop reads,
//     for ping cadence, clamp(2 × SRTT, 5s, 30s); the per-ping wait,
//     clamp(4 × RTO × (1 + Instability), 1s, 15s) with a 5s floor until the
//     estimator has 8 samples; and the unanswered pings in a row that end
//     the session, 5 raised on a lossy path to at most 10. Reads the
//     session's own measured round trips, their instability and the
//     keepalive's probe loss.
//   - node.adaptiveRPCTimeout(session) for the default RPC
//     deadline: clamp(20 × SRTT, 5s, 30s).

func (g Grade) BetterThan(other Grade) bool { return g > other }
func (g Grade) AtLeast(minimum Grade) bool  { return g >= minimum }
func (g Grade) IsConnected() bool           { return g > GradeF }

// CanCoexistWith reports whether two sessions of these grades may be held to
// the same peer at once: they may exactly when their grades DIFFER, because a
// lower-grade session is useful only as a dormant fallback for a different
// transport class.
//
// 🛑 REGISTRATION DOES NOT CONSULT THIS. registerMeshSession's lower-grade arm
// sits inside `newGrade < oldGrade`, which already implies the grades differ,
// so a call there would be a tautology whose rejection could never fire; a
// strictly lower grade is accepted unconditionally as a dormant fallback.
//
// It stays because it is EXPORTED on a published module
// (github.com/bbmumford/loom) whose consumers pin tagged versions: a
// workspace census bounds in-tree callers only and says nothing about
// off-tree ones, and the module proxy caches by content permanently.
// Deleting it would be a breaking change to a shipped API.
func (g Grade) CanCoexistWith(other Grade) bool { return g != other }

func (g Grade) UpgradeTarget() Grade {
	switch g {
	case GradeF, GradeC:
		return GradeB
	case GradeB:
		return GradeA
	default:
		return GradeF
	}
}

func (g Grade) PreferredProtocol() aether.Protocol {
	switch g {
	case GradeA:
		return aether.ProtoNoise
	case GradeB:
		return aether.ProtoQUIC
	case GradeC:
		return aether.ProtoWebSocket
	default:
		return aether.ProtoUnknown
	}
}

// MaxSupportedGrade estimates the highest grade a node behind a NAT with this
// RFC 5780 classification can support: an endpoint-independent mapping keeps
// one reflexive address for every peer, so direct UDP (grade A) works whatever
// the filtering, which hole-punching opens; a destination-dependent mapping
// gives each peer another address, so the best is a reliable stream (grade B);
// an unknown mapping promises nothing better than grade C.
func MaxSupportedGrade(b aether.NATBehaviour) Grade {
	switch b.Mapping {
	case aether.MappingEndpointIndependent:
		return GradeA
	case aether.MappingAddressDependent, aether.MappingAddressPortDependent:
		return GradeB
	default:
		return GradeC
	}
}

// OperationClass categorizes RPC operations by transport requirements. The
// zero value is OpClassStandard, the class node's forwarder applies to a
// request that names none.
type OperationClass int

const (
	OpClassStandard OperationClass = iota
	OpClassBulk
	OpClassRealtime
	OpClassCritical
)

// ParseOperationClass maps the "opClass" request hint that
// dispatch.WithOpClass sets to its class. An empty hint is OpClassStandard.
// Any other name returns false: node's forwarder refuses such a request
// rather than holding it to some other class's floor, so a misspelt or
// invented class can never select the weakest floor.
func ParseOperationClass(name string) (OperationClass, bool) {
	switch name {
	case "", "standard":
		return OpClassStandard, true
	case "bulk":
		return OpClassBulk, true
	case "realtime":
		return OpClassRealtime, true
	case "critical":
		return OpClassCritical, true
	default:
		return 0, false
	}
}

// MinGrade is the lowest route grade the class may be forwarded over. A value
// outside the four declared classes has no floor of its own and gets
// Standard's; the forwarder never reaches it, because ParseOperationClass
// refuses an unknown name first.
func (oc OperationClass) MinGrade() Grade {
	switch oc {
	case OpClassBulk:
		return GradeF
	case OpClassStandard:
		return GradeC
	case OpClassRealtime, OpClassCritical:
		return GradeB
	default:
		return GradeC
	}
}

func (oc OperationClass) String() string {
	switch oc {
	case OpClassBulk:
		return "bulk"
	case OpClassStandard:
		return "standard"
	case OpClassRealtime:
		return "realtime"
	case OpClassCritical:
		return "critical"
	default:
		return "unknown"
	}
}
