/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package storage

import (
	"context"
	"strings"
	"testing"

	"github.com/bbmumford/argus"
	"github.com/bbmumford/loom/internal/debugcapture"
)

// Storage logs its reads and writes when DEBUG names its namespaces: each
// disk-store put and get (mesh.node.storage.disk), each chunk a fetch backend
// fails (mesh.node.storage.backend) and each manifest fetch
// (mesh.node.storage); nothing is written while DEBUG names another.
func TestStorageLogsItsReadsAndWritesThroughItsNamespaces(t *testing.T) {
	out := debugcapture.On(t, "mesh.other")
	data := []byte("chunk bytes")
	h := Digest(data)
	missing := Digest([]byte("absent"))
	exercise := func() {
		ds, err := NewDiskStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := ds.Put(h, data); err != nil {
			t.Fatal(err)
		}
		if _, err := ds.Get(h); err != nil {
			t.Fatal(err)
		}
		l, err := NewLeech(ds, stubChain{}, WithLeechFetchers(stubFetcher{}))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := l.FetchByID(context.Background(), missing, nil); err == nil {
			t.Fatal("a manifest the chain cannot match fetched")
		}
		if _, err := l.obtainChunk(context.Background(), ChunkRef{Hash: missing}); err == nil {
			t.Fatal("a chunk no backend holds was obtained")
		}
	}
	exercise()
	if got := out.String(); got != "" {
		t.Fatalf("storage wrote with DEBUG naming another namespace: %q", got)
	}
	argus.SetTags([]string{"mesh.node.storage", "mesh.node.storage.disk", "mesh.node.storage.backend"})
	exercise()
	got := out.String()
	for _, want := range []string{
		"[DEBUG:mesh.node.storage.disk] put chunk " + h.Hex() + ": 11 bytes",
		"[DEBUG:mesh.node.storage.disk] get chunk " + h.Hex() + ": 11 bytes",
		"[DEBUG:mesh.node.storage] fetch of manifest " + missing.Hex() + " failed: ",
		"[DEBUG:mesh.node.storage.backend] chunk " + missing.Hex() + " from storage.stubFetcher failed: ",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("output lacks %q; it holds:\n%s", want, got)
		}
	}
}
