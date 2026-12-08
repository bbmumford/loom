/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package transport

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/bbmumford/argus"
	task "github.com/bbmumford/loom/core/task"
	"github.com/bbmumford/loom/core/task/gateway"
	"github.com/bbmumford/loom/internal/debugcapture"
)

// The task transport logs each offer and assignment it publishes and each
// bid and result it hands to the gateway through mesh.task.transport when
// DEBUG names it, and writes nothing while DEBUG names another namespace.
func TestTheTaskTransportLogsItsMessagesThroughItsNamespace(t *testing.T) {
	out := debugcapture.On(t, "mesh.other")
	run := func(id string) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		gw, err := gateway.NewGateway(gateway.GatewayConfig{ID: "gw-debug"}, gateway.WithExecutionPrincipalReader(testPrincipalReader{}))
		if err != nil {
			t.Fatal(err)
		}
		if err := gw.Start(ctx); err != nil {
			t.Fatal(err)
		}
		defer gw.Stop()
		mt := newMockTransport()
		binding := BindGateway(ctx, gw, mt)
		defer func() { binding.Stop(); binding.Wait() }()
		if err := gw.EnqueueAuthorized(testPrincipalContext(t), &task.Task{ID: id, Partition: "p", Role: "role"}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-mt.offers:
		case <-time.After(2 * time.Second):
			t.Fatal("offer not forwarded")
		}
		mt.bids <- task.Bid{TaskID: id, NodeID: "node-1", CapacityScore: 1, ReceivedAt: time.Now()}
		var a task.Assignment
		select {
		case a = <-mt.assignments:
		case <-time.After(2 * time.Second):
			t.Fatal("assignment not forwarded")
		}
		mt.results <- task.ResultReport{Result: task.Result{TaskID: id, NodeID: a.Primary, Fence: a.Fence, Status: task.ResultStatusOK}}
		if id == "job-on" {
			waitForLines(t, out, "the task transport",
				"[DEBUG:mesh.task.transport] offer for task job-on published (error: <nil>)",
				"[DEBUG:mesh.task.transport] bid from node-1 for task job-on handed to the gateway",
				"[DEBUG:mesh.task.transport] assignment of task job-on to node-1 published (error: <nil>)",
				"[DEBUG:mesh.task.transport] result of task job-on from node-1 ")
		}
	}
	run("job-off")
	if got := out.String(); got != "" {
		t.Fatalf("the task transport wrote with DEBUG naming another namespace: %q", got)
	}
	argus.SetTags([]string{"mesh.task.transport"})
	run("job-on")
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
