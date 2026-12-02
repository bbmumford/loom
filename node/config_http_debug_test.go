/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bbmumford/argus"
	"github.com/bbmumford/loom/internal/debugcapture"
)

// Node configuration logs its refusals through mesh.node.config and the
// snapshot endpoint logs each request's outcome through mesh.node.http when
// DEBUG names them; nothing is written while DEBUG names another namespace.
func TestConfigAndHTTPLogTheirEventsThroughTheirNamespaces(t *testing.T) {
	out := debugcapture.On(t, "mesh.other")
	exercise := func() {
		if err := (&Config{}).Validate(); err == nil {
			t.Fatal("an empty config validated")
		}
		rt := &Runtime{}
		rt.SnapshotHandler()(httptest.NewRecorder(), joinRequest("198.51.100.7:5000", nil))
	}
	exercise()
	if got := out.String(); got != "" {
		t.Fatalf("config or HTTP wrote with DEBUG naming another namespace: %q", got)
	}
	argus.SetTags([]string{"mesh.node.config", "mesh.node.http"})
	exercise()
	got := out.String()
	for _, want := range []string{
		"[DEBUG:mesh.node.config] config refused: service name is required",
		"[DEBUG:mesh.node.http] snapshot request from 198.51.100.7 refused: no auth token",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("output lacks %q; it holds:\n%s", want, got)
		}
	}
}
