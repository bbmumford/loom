/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package bloom

import (
	"strings"
	"testing"

	"github.com/bbmumford/argus"
	"github.com/bbmumford/loom/internal/debugcapture"
)

// The bloom filters log their events through mesh.internal.bloom when DEBUG
// names it, and write nothing while DEBUG names only another namespace.
func TestBloomLogsItsEventsThroughItsNamespace(t *testing.T) {
	out := debugcapture.On(t, "mesh.other")
	exercise := func() {
		m := NewBloomFilterManager(BloomConfig{ExpectedElements: 0, FalsePositiveRate: 2})
		m.GetOrCreate("scope-a")
		m.Set("scope-a", NewBloomFilter(10, 0.01))
		m.Clear()
		if _, err := DeserializeBloomFilter([]byte{1, 2}); err == nil {
			t.Fatal("a 2-byte serialized filter decoded")
		}
	}
	exercise()
	if got := out.String(); got != "" {
		t.Fatalf("bloom wrote with DEBUG naming another namespace: %q", got)
	}
	argus.SetTags([]string{"mesh.internal.bloom"})
	exercise()
	got := out.String()
	for _, want := range []string{
		"[DEBUG:mesh.internal.bloom] new filter: 0 expected elements, sized for 1",
		"new filter: false-positive rate 2 is outside (0, 1), using 0.01",
		"new filter: 10 bits, 7 hashes for 1 elements at false-positive rate 0.01",
		`new filter for scope "scope-a"`,
		`filter set for scope "scope-a" (replaced: true)`,
		"dropped the filters of 1 scopes",
		"refused serialized filter: 2 bytes, shorter than its 12-byte header",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("mesh.internal.bloom output lacks %q; it holds:\n%s", want, got)
		}
	}
}
