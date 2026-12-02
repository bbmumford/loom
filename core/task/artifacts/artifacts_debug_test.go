/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package artifacts

import (
	"strings"
	"testing"
	"time"

	"github.com/bbmumford/argus"
	"github.com/bbmumford/loom/internal/debugcapture"
)

// A manifest reference that does not decode is refused through
// mesh.task.artifacts.types when DEBUG names it, and nothing is written while
// DEBUG names another namespace.
func TestArtifactsLogARefusedManifestReferenceThroughItsNamespace(t *testing.T) {
	out := debugcapture.On(t, "mesh.other")
	exercise := func() {
		var ref ManifestRef
		if err := ref.UnmarshalJSON([]byte(`"not-hex"`)); err == nil {
			t.Fatal("a manifest reference of non-hex text decoded")
		}
	}
	exercise()
	if got := out.String(); got != "" {
		t.Fatalf("artifacts wrote with DEBUG naming another namespace: %q", got)
	}
	argus.SetTags([]string{"mesh.task.artifacts.types"})
	exercise()
	waitForLines(t, out, "artifacts", `[DEBUG:mesh.task.artifacts.types] manifest reference "not-hex" refused: `)
}

// waitForLines waits up to two seconds for out to hold every line in want, the
// events a goroutine of the code under test may still be writing.
func waitForLines(t *testing.T, out *debugcapture.Capture, ns string, want ...string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		got, missing := out.String(), ""
		for _, w := range want {
			if !strings.Contains(got, w) {
				missing = w
				break
			}
		}
		if missing == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s output lacks %q; it holds:\n%s", ns, missing, got)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
