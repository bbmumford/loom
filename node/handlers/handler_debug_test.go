/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package handlers

import (
	"context"
	"strings"
	"testing"

	"github.com/bbmumford/argus"
	"github.com/bbmumford/loom/internal/debugcapture"
)

// The handler registry logs the calls it refuses through mesh.node.handler
// when DEBUG names it (held while the node starts; no such handler), and
// writes nothing while DEBUG names another namespace.
func TestTheRegistryLogsItsRefusalsThroughItsNamespace(t *testing.T) {
	out := debugcapture.On(t, "mesh.other")
	exercise := func() {
		r := NewHandlerRegistry()
		r.HoldUntilReady()
		if _, err := r.Dispatch(context.Background(), &RPCRequest{Handler: "svc.op"}); err == nil {
			t.Fatal("a call was dispatched while the registry was held")
		}
		r.MarkReady()
		if _, err := r.Dispatch(context.Background(), &RPCRequest{Handler: "svc.op"}); err == nil {
			t.Fatal("a call to an unregistered handler was dispatched")
		}
	}
	exercise()
	if got := out.String(); got != "" {
		t.Fatalf("the registry wrote with DEBUG naming another namespace: %q", got)
	}
	argus.SetTags([]string{"mesh.node.handler"})
	exercise()
	got := out.String()
	for _, want := range []string{
		`[DEBUG:mesh.node.handler] call to "svc.op" refused (held): `,
		`[DEBUG:mesh.node.handler] call to "svc.op" refused (not found): `,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("output lacks %q; it holds:\n%s", want, got)
		}
	}
}
