/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

// Package debugcapture switches argus namespaces on for one test and keeps
// what argus writes, so a package's tests can assert the debug events it logs
// through its namespace, and that nothing is written while DEBUG names another.
package debugcapture

import (
	"bytes"
	"os"
	"sync"
	"testing"

	"github.com/bbmumford/argus"
)

// Capture holds what argus wrote while a test ran. Goroutines a test starts may
// log while the test reads, so writes and reads share a mutex.
type Capture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// Write keeps p; argus's writer calls it.
func (c *Capture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

// String returns everything written so far.
func (c *Capture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

// Reset drops everything written so far.
func (c *Capture) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.buf.Reset()
}

// On points argus's writer at a new Capture and sets the DEBUG tag list to
// tags for the rest of t, as an endpoint's DEBUG would; t's cleanup restores
// the environment's list and the standard error writer.
func On(t testing.TB, tags ...string) *Capture {
	t.Helper()
	c := &Capture{}
	argus.Configure(false, c)
	argus.SetTags(tags)
	t.Cleanup(func() {
		argus.SetTags(nil)
		argus.Configure(false, os.Stderr)
	})
	return c
}
