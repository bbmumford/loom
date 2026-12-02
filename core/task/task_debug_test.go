/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package task

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/bbmumford/argus"
	"github.com/bbmumford/loom/internal/debugcapture"
)

// The task domain logs handler registrations and lookups (mesh.task.domain),
// capacity scores (mesh.task.resources) and retry clones (mesh.task.types)
// when DEBUG names them, and writes nothing while DEBUG names another.
func TestTheTaskDomainLogsItsEventsThroughItsNamespaces(t *testing.T) {
	out := debugcapture.On(t, "mesh.other")
	exercise := func() {
		r := NewRegistry()
		_ = r.Register(HandlerRegistration{})
		_ = r.Register(HandlerRegistration{TaskType: "demo", Handler: FuncHandler{Type: "demo", Fn: func(context.Context, *Task) ([]byte, error) { return nil, nil }}})
		r.Handler("missing")
		ComputeCapacityScore(ResourceSnapshot{CPUFree: 1, DiskFree: 1}, DefaultResourceWeights())
		(&Task{ID: "job-7", Attempt: 2}).CloneForRetry()
	}
	exercise()
	if got := out.String(); got != "" {
		t.Fatalf("the task domain wrote with DEBUG naming another namespace: %q", got)
	}
	argus.SetTags([]string{"mesh.task.domain", "mesh.task.resources", "mesh.task.types"})
	exercise()
	waitForLines(t, out, "the task domain",
		"[DEBUG:mesh.task.domain] handler registration refused: no task type",
		`[DEBUG:mesh.task.domain] handler registered for task type "demo" (replaced: false)`,
		`[DEBUG:mesh.task.domain] no handler for task type "missing"`,
		"[DEBUG:mesh.task.resources] capacity score ",
		"[DEBUG:mesh.task.types] task job-7: retry clone for attempt 3")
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
