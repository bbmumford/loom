/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package manager

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"testing"

	"github.com/ORBTR/aether"
	"github.com/ORBTR/aether/noise"
)

func testSharedTransportConfig(t *testing.T) noise.NoiseTransportConfig {
	t.Helper()
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return noise.NoiseTransportConfig{
		PrivateKey:  priv,
		NetworkKeys: []string{"default-shared-key"},
		ListenAddr:  "127.0.0.1:0",
	}
}

func TestSharedTransport_RegisterPartition(t *testing.T) {
	st, err := NewSharedTransport(testSharedTransportConfig(t))
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	keys := [][]byte{[]byte("psk-tenant-A")}
	if err := st.RegisterPartition("tenant-A", keys); err != nil {
		t.Fatalf("register: %v", err)
	}
	if st.PartitionCount() != 1 {
		t.Errorf("count = %d, want 1", st.PartitionCount())
	}
}

func TestSharedTransport_RegisterPartition_Duplicate(t *testing.T) {
	st, err := NewSharedTransport(testSharedTransportConfig(t))
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	keys := [][]byte{[]byte("psk-tenant-A")}
	if err := st.RegisterPartition("tenant-A", keys); err != nil {
		t.Fatalf("st.RegisterPartition: %v", err)
	}

	err = st.RegisterPartition("tenant-A", keys)
	if err != ErrSharedPartitionExists {
		t.Fatalf("err = %v, want ErrSharedPartitionExists", err)
	}
}

func TestSharedTransport_RegisterPartition_NoKeys(t *testing.T) {
	st, err := NewSharedTransport(testSharedTransportConfig(t))
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	err = st.RegisterPartition("tenant-A", nil)
	if err != ErrSharedNoKeysForPartition {
		t.Fatalf("err = %v, want ErrSharedNoKeysForPartition", err)
	}
}

// An empty partition ID is refused even with keys, and nothing is stored, so
// Partitions (which the node's advertised dial partition reads) never lists "".
func TestSharedTransport_RegisterPartition_EmptyIDRefused(t *testing.T) {
	st, err := NewSharedTransport(testSharedTransportConfig(t))
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	err = st.RegisterPartition("", [][]byte{[]byte("psk-empty")})
	if !errors.Is(err, ErrSharedEmptyPartition) {
		t.Fatalf("err = %v, want ErrSharedEmptyPartition", err)
	}
	if n := st.PartitionCount(); n != 0 {
		t.Errorf("count = %d, want 0", n)
	}
	if got := st.Partitions(); len(got) != 0 {
		t.Errorf("Partitions() = %v, want none", got)
	}
}

func TestSharedTransport_RemovePartition(t *testing.T) {
	st, err := NewSharedTransport(testSharedTransportConfig(t))
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	if err := st.RegisterPartition("tenant-A", [][]byte{[]byte("key")}); err != nil {
		t.Fatalf("st.RegisterPartition: %v", err)
	}
	if err := st.RemovePartition("tenant-A"); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if st.PartitionCount() != 0 {
		t.Errorf("count = %d, want 0", st.PartitionCount())
	}
}

func TestSharedTransport_RemovePartition_NotFound(t *testing.T) {
	st, err := NewSharedTransport(testSharedTransportConfig(t))
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	err = st.RemovePartition("nonexistent")
	if err != ErrSharedPartitionNotFound {
		t.Fatalf("err = %v, want ErrSharedPartitionNotFound", err)
	}
}

func TestSharedTransport_ResolveKeys(t *testing.T) {
	st, err := NewSharedTransport(testSharedTransportConfig(t))
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	keys := [][]byte{[]byte("active-key"), []byte("old-key")}
	if err := st.RegisterPartition("tenant-A", keys); err != nil {
		t.Fatalf("st.RegisterPartition: %v", err)
	}

	resolved, err := st.ResolveKeys("tenant-A")
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if len(resolved) != 2 {
		t.Errorf("resolved count = %d, want 2", len(resolved))
	}
}

func TestSharedTransport_ResolveKeys_NotFound(t *testing.T) {
	st, err := NewSharedTransport(testSharedTransportConfig(t))
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	_, err = st.ResolveKeys("nonexistent")
	if err == nil {
		t.Fatal("expected error for unknown tenant")
	}
}

func TestSharedTransport_UpdatePartitionKeys(t *testing.T) {
	st, err := NewSharedTransport(testSharedTransportConfig(t))
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	if err := st.RegisterPartition("tenant-A", [][]byte{[]byte("old-key")}); err != nil {
		t.Fatalf("st.RegisterPartition: %v", err)
	}

	newKeys := [][]byte{[]byte("new-key"), []byte("old-key")}
	if err := st.UpdatePartitionKeys("tenant-A", newKeys); err != nil {
		t.Fatalf("update: %v", err)
	}

	resolved, _ := st.ResolveKeys("tenant-A")
	if string(resolved[0]) != "new-key" {
		t.Errorf("active key = %q, want %q", resolved[0], "new-key")
	}
}

func TestSharedTransport_UpdatePartitionKeys_NotFound(t *testing.T) {
	st, err := NewSharedTransport(testSharedTransportConfig(t))
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	err = st.UpdatePartitionKeys("nonexistent", [][]byte{[]byte("key")})
	if err != ErrSharedPartitionNotFound {
		t.Fatalf("err = %v, want ErrSharedPartitionNotFound", err)
	}
}

func TestSharedTransport_Dial_NoPartitionInCtx(t *testing.T) {
	st, err := NewSharedTransport(testSharedTransportConfig(t))
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	// Dial without partition in context should fail
	_, err = st.Dial(context.Background(), aether.Target{
		NodeID:  "test-node",
		Address: "127.0.0.1:9999",
	})
	if err != ErrSharedNoPartitionInCtx {
		t.Fatalf("err = %v, want ErrSharedNoPartitionInCtx", err)
	}
}

func TestSharedTransport_Dial_UnknownPartition(t *testing.T) {
	st, err := NewSharedTransport(testSharedTransportConfig(t))
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	// Dial with unknown partition in context
	ctx := WithPartitionID(context.Background(), "unknown-tenant")
	_, err = st.Dial(ctx, aether.Target{
		NodeID:  "test-node",
		Address: "127.0.0.1:9999",
	})
	if err == nil {
		t.Fatal("expected error for unknown tenant")
	}
}

func TestSharedTransport_KeyIsolation(t *testing.T) {
	st, err := NewSharedTransport(testSharedTransportConfig(t))
	if err != nil {
		t.Fatalf("new: %v", err)
	}

	keyA := [][]byte{[]byte("psk-alpha")}
	keyB := [][]byte{[]byte("psk-beta")}
	if err := st.RegisterPartition("alpha", keyA); err != nil {
		t.Fatalf("st.RegisterPartition: %v", err)
	}
	if err := st.RegisterPartition("beta", keyB); err != nil {
		t.Fatalf("st.RegisterPartition: %v", err)
	}

	resolvedA, _ := st.ResolveKeys("alpha")
	resolvedB, _ := st.ResolveKeys("beta")

	if string(resolvedA[0]) == string(resolvedB[0]) {
		t.Error("different partitions returned same key")
	}
	if string(resolvedA[0]) != "psk-alpha" {
		t.Errorf("alpha key = %q, want %q", resolvedA[0], "psk-alpha")
	}
	if string(resolvedB[0]) != "psk-beta" {
		t.Errorf("beta key = %q, want %q", resolvedB[0], "psk-beta")
	}
}

func TestTransportManager_ContextInjection(t *testing.T) {
	// Verify that TransportManager.Dial injects partition ID into context.
	// We use a custom transport that captures the context.
	var capturedCtx context.Context
	captureTx := &contextCapturingTransport{
		captureCtx: func(ctx context.Context) { capturedCtx = ctx },
	}

	mgr := New()
	if err := mgr.Register(aether.ScopeID("test-tenant"), captureTx); err != nil {
		t.Fatalf("mgr.Register: %v", err)
	}

	_, _ = mgr.Dial(context.Background(), "test-tenant", aether.Target{
		NodeID:  "node",
		Address: "127.0.0.1:0",
	})

	if capturedCtx == nil {
		t.Fatal("context was not captured")
	}
	tid, ok := PartitionIDFromContext(capturedCtx)
	if !ok {
		t.Fatal("tenant ID not found in context")
	}
	if tid != "test-tenant" {
		t.Errorf("tenant = %q, want %q", tid, "test-tenant")
	}
}

// contextCapturingTransport captures the context passed to Dial for inspection.
type contextCapturingTransport struct {
	captureCtx func(context.Context)
}

func (t *contextCapturingTransport) Dial(ctx context.Context, _ aether.Target) (aether.Connection, error) {
	if t.captureCtx != nil {
		t.captureCtx(ctx)
	}
	return &mockSession{nodeID: "captured"}, nil
}

func (t *contextCapturingTransport) Listen(_ context.Context) (aether.Listener, error) {
	return nil, nil
}

func (t *contextCapturingTransport) Close() error { return nil }
