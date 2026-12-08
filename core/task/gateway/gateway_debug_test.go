/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package gateway

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/bbmumford/argus"
	task "github.com/bbmumford/loom/core/task"
	"github.com/bbmumford/loom/internal/debugcapture"
)

// The gateway logs admissions, refusals, assignments and terminal outcomes
// (mesh.task.gateway) and each offer issued and bid recorded
// (mesh.task.gateway.aliases) when DEBUG names them, and writes nothing while
// DEBUG names another namespace.
func TestTheGatewayLogsItsEventsThroughItsNamespaces(t *testing.T) {
	out := debugcapture.On(t, "mesh.other")
	run := func(id string) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		gw, err := NewGateway(GatewayConfig{ID: "gw-debug"}, WithExecutionPrincipalReader(gatewayPrincipalReader{}))
		if err != nil {
			t.Fatal(err)
		}
		if err := gw.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer gw.Stop()
		tk := &task.Task{ID: id, Partition: "p", Role: "role"}
		if err := enqueueAs(t, gw, tk); err != nil {
			t.Fatal(err)
		}
		if err := enqueueAs(t, gw, &task.Task{ID: id}); err == nil {
			t.Fatal("a second task with the same ID was admitted")
		}
		var offer task.TaskOffer
		select {
		case offer = <-gw.Offers():
		case <-time.After(2 * time.Second):
			t.Fatal("no offer")
		}
		gw.BidSink() <- task.Bid{TaskID: id, OfferToken: offer.OfferToken, NodeID: "node-1", CapacityScore: 1, ReceivedAt: time.Now()}
		var a task.Assignment
		select {
		case a = <-gw.Assignments():
		case <-time.After(2 * time.Second):
			t.Fatal("no assignment")
		}
		gw.ResultSink() <- task.ResultReport{Result: task.Result{TaskID: id, NodeID: a.Primary, Fence: a.Fence, Status: task.ResultStatusOK}}
		for deadline := time.Now().Add(2 * time.Second); gw.StatusOf(tk) != task.TaskStatusCompleted; time.Sleep(2 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("task %s did not complete", id)
			}
		}
	}
	run("job-off")
	if got := out.String(); got != "" {
		t.Fatalf("the gateway wrote with DEBUG naming another namespace: %q", got)
	}
	argus.SetTags([]string{"mesh.task.gateway", "mesh.task.gateway.aliases"})
	run("job-on")
	waitForLines(t, out, "the gateway",
		`[DEBUG:mesh.task.gateway] task "job-on" admitted`,
		`[DEBUG:mesh.task.gateway] task "job-on" refused: task: task ID is already admitted`,
		"[DEBUG:mesh.task.gateway.aliases] offer for task job-on issued",
		"[DEBUG:mesh.task.gateway.aliases] bid from node-1 for task job-on recorded",
		"[DEBUG:mesh.task.gateway] task job-on assigned to node-1 (attempt 0",
		"[DEBUG:mesh.task.gateway] task job-on finished: ")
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
