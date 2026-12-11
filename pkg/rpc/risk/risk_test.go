/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package risk

import "testing"

// The zero value, and any value outside the four classes, is not declared.
func TestTheZeroValueAndUnknownValuesAreUndeclared(t *testing.T) {
	var zero Class
	if zero != Undeclared || zero.Declared() {
		t.Fatalf("the zero Class is %v (declared %v); want Undeclared", zero, zero.Declared())
	}
	if Class(99).Declared() || Class(99).String() != "undeclared" {
		t.Fatalf("an unknown value reads as %v (declared %v)", Class(99), Class(99).Declared())
	}
}

// Each class's name parses back to it, and a name no class carries is refused.
func TestEachClassRoundTripsThroughItsName(t *testing.T) {
	for _, c := range []Class{Read, Internal, External, Destructive} {
		got, ok := Parse(c.String())
		if !ok || got != c || !c.Declared() {
			t.Errorf("%v: Parse = %v, %v; declared %v", c, got, ok, c.Declared())
		}
	}
	for _, name := range []string{"", "undeclared", "Read", "write", "delete"} {
		if got, ok := Parse(name); ok || got != Undeclared {
			t.Errorf("Parse(%q) = %v, %v; want Undeclared, false", name, got, ok)
		}
	}
}
