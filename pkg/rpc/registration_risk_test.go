/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package rpc

import (
	"errors"
	"testing"

	"github.com/bbmumford/loom/pkg/rpc/risk"
)

// A handler whose Risk names none of the four classes is refused by every way a
// registry takes handlers, before anything is stored; each of the four classes
// is admitted.
func TestEveryRegistrationRefusesAnUndeclaredRisk(t *testing.T) {
	undeclared := Handler{Namespace: "test", Domain: "risk", Operation: "Undeclared", Scope: ScopeTag("partition"), Risk: risk.Undeclared}
	unknown := undeclared
	unknown.Operation, unknown.Risk = "Unknown", RiskClass(99)
	for name, register := range map[string]func(*Registry, Handler) error{
		"Register":      func(r *Registry, h Handler) error { return r.Register(h) },
		"RegisterAll":   func(r *Registry, h Handler) error { return r.RegisterAll([]Handler{h}) },
		"RegisterProxy": func(r *Registry, h Handler) error { return r.RegisterProxy([]Handler{h}) },
	} {
		for _, h := range []Handler{undeclared, unknown} {
			reg := NewRegistry()
			if err := register(reg, h); !errors.Is(err, ErrNoDeclaredRisk) {
				t.Errorf("%s %s: %v, want ErrNoDeclaredRisk", name, h.Operation, err)
			}
			if reg.Count() != 0 || len(reg.Roles()) != 0 {
				t.Errorf("%s %s: a refused registration stored %d handlers", name, h.Operation, reg.Count())
			}
		}
	}
	reg := NewRegistry()
	for _, r := range []RiskClass{RiskRead, RiskInternal, RiskExternal, RiskDestructive} {
		h := Handler{Namespace: "test", Domain: "risk", Operation: "Declared" + r.String(), Scope: ScopeTag("partition"), Risk: r}
		if err := reg.Register(h); err != nil {
			t.Errorf("Register a %v handler: %v", r, err)
		}
	}
	if reg.Count() != 4 {
		t.Fatalf("Count = %d, want the four declared handlers", reg.Count())
	}
}
