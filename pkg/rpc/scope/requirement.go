package scope

import (
	"slices"
	"strings"
)

// Requirement is an operation's authorization requirement, declared at handler
// registration in place of a ScopeTag. Authority is TWO arms and NO identity level:
// a warrant CAPABILITY, or a census-resolved identity whose authorization is a
// nexus-graph relationship the handler resolves. Whatever entities the handler's
// nexus check reasons about are opaque here; the seam never names or ranks them.
// Kind selects the arm; Cap is read only for ArmCapability, and the set of an
// ArmAnyCapability requirement only through Caps. The set is held behind an
// unexported pointer so a Requirement stays comparable and only AnyCapability
// builds one.
type Requirement struct {
	Kind ArmKind
	Cap  string
	any  *capabilitySet
}

// capabilitySet is an ArmAnyCapability requirement's capabilities, sorted and
// without repeats, never changed after AnyCapability builds it.
type capabilitySet struct{ caps []string }

// ArmKind is how an operation is authorized. There is no identity level:
// authority is a capability, or a nexus relationship the handler resolves.
type ArmKind int

const (
	// ArmUnset is the zero value: no arm was declared. Authorize denies it and
	// rpc.Registry refuses a handler that declares it, so a Requirement left
	// unset can never admit — an open op must say so through Open().
	ArmUnset ArmKind = iota
	// ArmOpen — no authorization (liveness, public status). Always admits, and
	// only when declared explicitly.
	ArmOpen
	// ArmCapability — a warrant capability admits it. The seam checks the identity
	// holds it (an operator-only op, or a role-gated op that opted into a capability).
	ArmCapability
	// ArmNexus — a census-resolved identity is required (the seam's authn gate: the
	// opaque partition is present, fail-closed if not); authorization is the
	// handler's nexus-graph resolution, not a capability and not a level.
	ArmNexus
	// ArmAnyCapability — any one of a set of warrant capabilities admits it, each
	// judged by the same Authorizer exactly as an ArmCapability requirement for it
	// alone would be. An empty set admits nothing: Authorize denies it and
	// rpc.Registry refuses a handler declaring it.
	ArmAnyCapability
)

// Open is the requirement for an unauthenticated op.
func Open() Requirement { return Requirement{Kind: ArmOpen} }

// Capability is the requirement for a capability-arm op admitted by cap, a
// warrant capability string loom hands unparsed to the injected Authorizer.
func Capability(cap string) Requirement { return Requirement{Kind: ArmCapability, Cap: cap} }

// AnyCapability is the requirement for an op any one of caps admits. The set is
// copied, sorted and stripped of repeats, so two requirements naming the same
// capabilities in any order advertise alike. AnyCapability() names none, and
// such a requirement admits nothing.
func AnyCapability(caps ...string) Requirement {
	set := slices.Clone(caps)
	slices.Sort(set)
	return Requirement{Kind: ArmAnyCapability, any: &capabilitySet{caps: slices.Compact(set)}}
}

// Caps is every capability that admits the requirement: Cap alone for an
// ArmCapability requirement, a copy of the set for an ArmAnyCapability one, and
// none for any other arm. A consumer that gives each capability a route or a
// grant reads it, so the capabilities of both arms reach it alike.
func (r Requirement) Caps() []string {
	switch r.Kind {
	case ArmCapability:
		if r.Cap == "" {
			return nil
		}
		return []string{r.Cap}
	case ArmAnyCapability:
		if r.any == nil {
			return nil
		}
		return slices.Clone(r.any.caps)
	}
	return nil
}

// Valid reports whether the requirement can admit anyone: an arm is declared, a
// capability arm names its capability, and an any-of arm names at least one,
// none of them empty. rpc.Registry refuses a handler whose requirement is not.
func (r Requirement) Valid() bool {
	switch r.Kind {
	case ArmOpen, ArmNexus:
		return true
	case ArmCapability:
		return r.Cap != ""
	case ArmAnyCapability:
		return r.any != nil && len(r.any.caps) > 0 && !slices.Contains(r.any.caps, "")
	}
	return false
}

// Nexus is the requirement for a nexus-arm op: a census-resolved identity, with the
// handler owning authorization through its nexus-graph resolution.
func Nexus() Requirement { return Requirement{Kind: ArmNexus} }

// AdvertisedRequirement renders what an operation asks of a caller in the form its
// peer record carries, from the two fields rpc.EnforceScope judges it by: req when
// set, the tag otherwise. An Open requirement and ScopeNone both admit every caller
// with no policy consulted, the one case loom decides itself, so both read "open".
// Every other tag reads as declared, because a consumer's PresencePolicy decides
// what each admits. node's PeerPublisher writes it per operation and
// ports.JudgeHandlerAdverts compares it across the nodes advertising the operation.
func AdvertisedRequirement(req *Requirement, tag ScopeTag) string {
	if req != nil {
		switch req.Kind {
		case ArmOpen:
			return "open"
		case ArmCapability:
			return "capability:" + req.Cap
		case ArmAnyCapability:
			return "anyCapability:" + strings.Join(req.Caps(), ",")
		case ArmNexus:
			return "nexus"
		default:
			return "unset"
		}
	}
	if tag == ScopeNone {
		return "open"
	}
	return "scope:" + string(tag)
}

// Authorizer is the capability-arm seam: reports whether the sealed principal holds
// capability cap. It receives the AuthenticatedPrincipal — the identity coupled with
// its granted scope strings (principal.Scopes()) — because caps are resolved over the
// caller's HELD grants, which live on the principal, not the bare identity. A
// warrant-backed authorizer (a consumer's warrant.Authorizer adapter that runs its
// cap grammar over principal.Scopes()) satisfies it; the composition root injects one.
// loom defines only the interface — it never imports warrant. A nil Authorizer makes
// every capability-arm op fail closed.
type Authorizer interface {
	HasCapability(principal AuthenticatedPrincipal, cap string) bool
}

// Policy enforces the seam-owned part of each arm over a sealed AuthenticatedPrincipal.
// It holds only the injected capability authorizer; the nexus arm needs no
// dependency (an authn check on the principal's opaque partition).
type Policy struct {
	az Authorizer
}

// NewPolicy builds a policy over a capability authorizer. az may be nil, in which
// case every capability-arm op fails closed (never silently admits).
func NewPolicy(az Authorizer) *Policy { return &Policy{az: az} }

// Authorize reports whether the sealed principal may invoke an op with the given
// requirement, and a non-authoritative reason when it may not. FAIL-CLOSED throughout:
// an unset or unknown arm, a capability-arm op with no declared capability or no authorizer, a
// capability the principal's grants do not confer, or a nexus-arm identity with no
// resolved partition all DENY. The reason is a diagnostic only; callers must not parse it.
func (p *Policy) Authorize(req Requirement, principal AuthenticatedPrincipal) (allowed bool, reason string) {
	switch req.Kind {
	case ArmUnset:
		return false, "requirement declares no authorization arm"
	case ArmOpen:
		return true, ""
	case ArmCapability:
		if req.Cap == "" {
			return false, "capability-arm op declared no capability"
		}
		if p.az == nil {
			return false, "no capability authorizer configured"
		}
		if p.az.HasCapability(principal, req.Cap) {
			return true, ""
		}
		return false, "principal grants do not confer the required capability"
	case ArmAnyCapability:
		if !req.Valid() {
			return false, "any-capability op declared no capability"
		}
		if p.az == nil {
			return false, "no capability authorizer configured"
		}
		for _, c := range req.any.caps {
			if p.az.HasCapability(principal, c) {
				return true, ""
			}
		}
		return false, "principal grants confer none of the capabilities that admit the op"
	case ArmNexus:
		if principal.Identity().Partition() == "" {
			return false, "requires a census-resolved identity"
		}
		// Census-resolved. Authorization is the handler's nexus-graph resolution.
		return true, ""
	default:
		return false, "unknown authorization arm"
	}
}
