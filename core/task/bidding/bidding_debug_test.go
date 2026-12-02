/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package bidding

import (
	"strings"
	"testing"
	"time"

	"github.com/bbmumford/argus"
	task "github.com/bbmumford/loom/core/task"
	"github.com/bbmumford/loom/internal/debugcapture"
)

// Bidding logs each bid it scores (mesh.task.bidding.aliases) and each award
// it decides (mesh.task.bidding) when DEBUG names them, and writes nothing
// while DEBUG names another namespace.
func TestBiddingLogsItsBidsAndAwardsThroughItsNamespaces(t *testing.T) {
	out := debugcapture.On(t, "mesh.other")
	now := time.Unix(10_000, 0)
	offer := task.TaskOffer{Task: &task.Task{ID: "job-1"}}
	exercise := func() {
		rule := ScoreRule{Policy: DefaultBidPolicy()}
		_, _ = rule.Award(offer, nil, AwardContext{Now: now})
		_, _ = rule.Award(offer, []task.Bid{
			{TaskID: "job-1", NodeID: "node-a", CapacityScore: 5, ReceivedAt: now},
			{TaskID: "job-1", NodeID: "node-b", CapacityScore: 9, ReceivedAt: now},
		}, AwardContext{Now: now})
	}
	exercise()
	if got := out.String(); got != "" {
		t.Fatalf("bidding wrote with DEBUG naming another namespace: %q", got)
	}
	argus.SetTags([]string{"mesh.task.bidding", "mesh.task.bidding.aliases"})
	exercise()
	waitForLines(t, out, "bidding",
		"[DEBUG:mesh.task.bidding] task job-1: no bids to award",
		"[DEBUG:mesh.task.bidding.aliases] task job-1: bid from node-a scored ",
		"[DEBUG:mesh.task.bidding] task job-1: awarded to node-b with score ")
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
