package scope

import (
	"slices"
	"strings"
	"testing"
)

// realmGrants admits a capability its grants name exactly, or one whose realm a
// realm-wide grant names ("orbtr" admits every "orbtr:..."): a fake authorizer
// with the realm-wide rule, so the any-of arm is judged against it.
type realmGrants []string

func (g realmGrants) HasCapability(_ AuthenticatedPrincipal, c string) bool {
	realm, _, _ := strings.Cut(c, ":")
	return slices.Contains(g, c) || slices.Contains(g, realm)
}

// An any-of requirement admits a caller holding one of its capabilities and
// refuses one holding none of them; each capability alone admits.
func TestAnyCapabilityAdmitsOneHeldAndRefusesNoneHeld(t *testing.T) {
	req := AnyCapability("orbtr:space.update", "orbtr:context.write")
	for _, held := range []string{"orbtr:space.update", "orbtr:context.write"} {
		if ok, why := NewPolicy(capSet{held: true}).Authorize(req, resolved("p1")); !ok {
			t.Fatalf("holding %s: refused (%s)", held, why)
		}
	}
	for name, held := range map[string]capSet{"none": {}, "another": {"orbtr:space.read": true}} {
		if ok, _ := NewPolicy(held).Authorize(req, resolved("p1")); ok {
			t.Fatalf("holding %s of the capabilities: admitted", name)
		}
	}
}

// A realm-wide grant satisfies an any-of requirement exactly when it satisfies
// one of its capabilities as a single requirement: the arm adds nothing a
// single requirement would not admit and takes nothing away.
func TestARealmWideGrantSatisfiesAnyOfExactlyAsItSatisfiesEachAlone(t *testing.T) {
	caps := []string{"orbtr:space.update", "orbtr:context.write", "orbtr.control:space.update"}
	for _, grants := range []realmGrants{{"orbtr"}, {"orbtr.control"}, {"other"}, {"orbtr:context.write"}, {}} {
		policy := NewPolicy(grants)
		for i := range caps {
			for j := range caps {
				anyOK, _ := policy.Authorize(AnyCapability(caps[i], caps[j]), resolved("p1"))
				alone1, _ := policy.Authorize(Capability(caps[i]), resolved("p1"))
				alone2, _ := policy.Authorize(Capability(caps[j]), resolved("p1"))
				if anyOK != (alone1 || alone2) {
					t.Fatalf("grants %v: AnyCapability(%s, %s) = %v, each alone %v, %v", grants, caps[i], caps[j], anyOK, alone1, alone2)
				}
			}
		}
	}
}

// An any-of requirement naming no capability, or an empty one, admits nobody:
// it is never an allow-all. Nor does one with no authorizer.
func TestAnEmptyAnyOfAdmitsNobody(t *testing.T) {
	everything := realmGrants{"orbtr", "orbtr.control", ""}
	for name, req := range map[string]Requirement{
		"no capabilities":  AnyCapability(),
		"empty capability": AnyCapability("orbtr:space.update", ""),
		"built bare":       {Kind: ArmAnyCapability},
	} {
		if req.Valid() {
			t.Fatalf("%s: Valid", name)
		}
		if ok, _ := NewPolicy(everything).Authorize(req, resolved("p1")); ok {
			t.Fatalf("%s: admitted", name)
		}
	}
	if ok, _ := NewPolicy(nil).Authorize(AnyCapability("orbtr:space.update"), resolved("p1")); ok {
		t.Fatal("no authorizer: admitted")
	}
}

// The set is copied, sorted and stripped of repeats: Caps hands back a copy,
// two requirements naming the same capabilities in any order advertise alike,
// and a requirement stays comparable.
func TestAnyCapabilityHoldsItsOwnSortedSet(t *testing.T) {
	in := []string{"orbtr:b", "orbtr:a", "orbtr:b"}
	req := AnyCapability(in...)
	in[0] = "orbtr:changed"
	got := req.Caps()
	if !slices.Equal(got, []string{"orbtr:a", "orbtr:b"}) {
		t.Fatalf("Caps = %v, want [orbtr:a orbtr:b]", got)
	}
	got[0] = "orbtr:changed"
	if req.Caps()[0] != "orbtr:a" {
		t.Fatal("a caller changed the requirement's set through Caps")
	}
	if a, b := AdvertisedRequirement(&req, ScopeNone), AdvertisedRequirement(ptr(AnyCapability("orbtr:a", "orbtr:b")), ScopeNone); a != b || a != "anyCapability:orbtr:a,orbtr:b" {
		t.Fatalf("advertised %q and %q, want both anyCapability:orbtr:a,orbtr:b", a, b)
	}
	if one, two := Capability("orbtr:a"), Capability("orbtr:a"); one != two || !slices.Equal(one.Caps(), []string{"orbtr:a"}) || Nexus().Caps() != nil {
		t.Fatal("Capability is not comparable, or Caps misreads a single or nexus arm")
	}
}

func ptr(r Requirement) *Requirement { return &r }
