/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package queue

import (
	"strings"
	"testing"
	"time"

	"github.com/bbmumford/argus"
	task "github.com/bbmumford/loom/core/task"
	"github.com/bbmumford/loom/internal/debugcapture"
)

// The queue logs each task queued and popped (mesh.task.queue.aliases) and its
// refusals and depth changes (mesh.task.queue) when DEBUG names them, and
// writes nothing while DEBUG names another namespace.
func TestTheQueueLogsItsMovesThroughItsNamespaces(t *testing.T) {
	out := debugcapture.On(t, "mesh.other")
	exercise := func() {
		q := NewTaskQueue(DefaultQueuePolicy())
		q.SetMaxDepth(1)
		q.Enqueue(&task.Task{ID: "job-1"})
		q.Enqueue(&task.Task{ID: "job-2"})
		q.Pop()
	}
	exercise()
	if got := out.String(); got != "" {
		t.Fatalf("the queue wrote with DEBUG naming another namespace: %q", got)
	}
	argus.SetTags([]string{"mesh.task.queue", "mesh.task.queue.aliases"})
	exercise()
	waitForLines(t, out, "the queue",
		"[DEBUG:mesh.task.queue] max depth ",
		"[DEBUG:mesh.task.queue.aliases] task job-1 queued with score ",
		"[DEBUG:mesh.task.queue] task job-2 refused: queue full at 1 (1 refused so far)",
		"[DEBUG:mesh.task.queue.aliases] task job-1 popped after ")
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
