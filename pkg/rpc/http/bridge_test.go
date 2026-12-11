/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package rpchttp

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/bbmumford/loom/pkg/rpc"
	"github.com/bbmumford/loom/pkg/rpc/scope"
)

// refPolicy is a CONSUMER-side reference PresencePolicy that reproduces the
// platform's historical presence semantics so the bridge's enforcement can be
// exercised. loom itself no longer contains this logic — the bridge delegates
// to whatever policy the registry carries; a nil policy fails closed.
func refPolicy(platforms ...string) scope.PresencePolicyFunc {
	allow := make(map[string]struct{}, len(platforms))
	for _, p := range platforms {
		if p != "" {
			allow[p] = struct{}{}
		}
	}
	return func(declared scope.ScopeTag, id scope.AuthenticatedIdentity) (bool, string) {
		partition := id.Scope(scope.AxisTransportPinned)
		switch declared {
		case scope.ScopeNone:
			return true, ""
		case scope.ScopeAllowlisted:
			if partition == "" {
				return false, "platform tenant required"
			}
			if _, ok := allow[partition]; !ok {
				return false, "tenant not in platform allowlist"
			}
		case scope.ScopePartition:
			if partition == "" {
				return false, "tenant required"
			}
		case scope.ScopeWithinPartition:
			if partition == "" {
				return false, "tenant required"
			}
			if id.Scope(scope.AxisWithinTransport) == "" {
				return false, "organisation required"
			}
		case scope.ScopeSubject:
			if partition == "" {
				return false, "tenant required"
			}
			if id.Subject == "" {
				return false, "user required"
			}
		default:
			return false, "unknown scope"
		}
		return true, ""
	}
}

// idAxes builds an opaque identity from the deployed axes, omitting any empty
// axis (an absent axis must stay absent).
func idAxes(partition, within, user string) rpc.AuthenticatedScopeIdentity {
	id := rpc.AuthenticatedScopeIdentity{Subject: user}
	if partition != "" {
		id.Scopes = append(id.Scopes, scope.ScopeValue{Name: scope.AxisTransportPinned, Value: partition})
	}
	if within != "" {
		id.Scopes = append(id.Scopes, scope.ScopeValue{Name: scope.AxisWithinTransport, Value: within})
	}
	return id
}

// The HTTP bridge's executeLocal and executeProxy MUST mirror
// Registry.Dispatch's pre-handler gates:
//   - rpc.EnforceScope on every handler regardless of mount style
//   - rpc.VerifyWebhookSignature on local execution paths
//
// These tests pin the fail-closed behaviour so future bridge edits cannot
// silently reopen the gap.

// stubHandler builds a registry handler with the given scope. Func echoes
// the request back as the response.
func stubHandler(scope rpc.ScopeTag) rpc.Handler {
	return rpc.Handler{
		Namespace: "test",
		Domain:    "rev081",
		Operation: "Op",
		Risk:      rpc.RiskRead,
		Func: func(ctx context.Context, req proto.Message) (proto.Message, error) {
			return req, nil
		},
		Request:  (*structpb.Struct)(nil),
		Response: (*structpb.Struct)(nil),
		Scope:    scope,
	}
}

// newBridgeWithHandler registers h in a fresh registry and returns the
// bridge + handler pointer.
func newBridgeWithHandler(t *testing.T, h rpc.Handler) (*Bridge, *rpc.Handler) {
	t.Helper()
	reg := rpc.NewRegistry()
	// Install a reference policy so declared scopes evaluate under realistic
	// semantics; without one, EnforceScope fails closed on every non-None
	// handler (exercised separately by the nil-policy tests).
	reg.SetPresencePolicy(refPolicy("orbtr", "hstles"))
	if err := reg.Register(h); err != nil {
		t.Fatalf("register: %v", err)
	}
	stored, ok := reg.Get(h.FQN())
	if !ok {
		t.Fatalf("registry lost handler %s", h.FQN())
	}
	return NewBridge(reg), stored
}

// newPostRequest builds a /rpc POST with empty JSON body and the given ctx.
func newPostRequest(ctx context.Context) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/rpc/test.rev081.Op", bytes.NewReader([]byte("{}")))
	return r.WithContext(ctx)
}

// TestExecuteLocal_ScopeSubject_Denied — missing user_id on a ScopeSubject
// handler must fail closed with ErrScopeDenied before the handler runs.
func TestExecuteLocal_ScopeSubject_Denied(t *testing.T) {
	bridge, h := newBridgeWithHandler(t, stubHandler(rpc.ScopeSubject))
	req := &structpb.Struct{}
	_, err := bridge.executeLocal(newPostRequest(context.Background()), h, req)
	if err == nil {
		t.Fatal("expected denial, got nil")
	}
	if !errors.Is(err, rpc.ErrScopeDenied) {
		t.Fatalf("expected ErrScopeDenied, got %v", err)
	}
	var be *bridgeError
	if !errors.As(err, &be) || be.status != http.StatusForbidden {
		t.Fatalf("expected 403 bridgeError, got %v", err)
	}
}

// TestExecuteLocal_ScopePartition_Denied — a missing partition on ScopePartition
// fails closed.
func TestExecuteLocal_ScopePartition_Denied(t *testing.T) {
	bridge, h := newBridgeWithHandler(t, stubHandler(rpc.ScopePartition))
	_, err := bridge.executeLocal(newPostRequest(context.Background()), h, &structpb.Struct{})
	if !errors.Is(err, rpc.ErrScopeDenied) {
		t.Fatalf("expected ErrScopeDenied, got %v", err)
	}
}

// TestExecuteLocal_ScopeNone_Passes — ScopeNone has no precondition; the
// handler must run and return its response.
func TestExecuteLocal_ScopeNone_Passes(t *testing.T) {
	bridge, h := newBridgeWithHandler(t, stubHandler(rpc.ScopeNone))
	out, err := bridge.executeLocal(newPostRequest(context.Background()), h, &structpb.Struct{})
	if err != nil {
		t.Fatalf("ScopeNone must pass, got %v", err)
	}
	if len(out) == 0 {
		t.Fatal("expected non-empty response body")
	}
}

// TestExecuteLocal_ScopeSubject_StampedCtx_Passes — positive path: a stamped
// ctx (partition and subject) satisfies ScopeSubject and the handler runs.
func TestExecuteLocal_ScopeSubject_StampedCtx_Passes(t *testing.T) {
	bridge, h := newBridgeWithHandler(t, stubHandler(rpc.ScopeSubject))
	ctx := rpc.WithAuthenticatedScopeIdentity(context.Background(), idAxes("orbtr", "", "u-1"))
	out, err := bridge.executeLocal(newPostRequest(ctx), h, &structpb.Struct{})
	if err != nil {
		t.Fatalf("stamped ctx must satisfy ScopeSubject, got %v", err)
	}
	if len(out) == 0 {
		t.Fatal("expected response body")
	}
}

func TestExecuteLocal_ScopeWithinPartition_IgnoresMutableWireHints(t *testing.T) {
	var calls int
	handler := stubHandler(rpc.ScopeWithinPartition)
	handler.Func = func(_ context.Context, req proto.Message) (proto.Message, error) {
		calls++
		return req, nil
	}
	bridge, h := newBridgeWithHandler(t, handler)

	hints := map[string]string{
		"tenantId":  "orbtr",
		"tenant_id": "other",
		"orgId":     "forged",
		"org_id":    "also-forged",
	}
	hintOnly := rpc.WithRPCContext(context.Background(), hints)
	hints["orgId"] = "mutated"
	_, err := bridge.executeLocal(newPostRequest(hintOnly), h, &structpb.Struct{})
	if !errors.Is(err, rpc.ErrScopeDenied) {
		t.Fatalf("wire-only tenant+org hints must deny with ErrScopeDenied, got %v", err)
	}
	if calls != 0 {
		t.Fatalf("handler ran on wire-only identity: calls=%d", calls)
	}

	exact := rpc.WithAuthenticatedScopeIdentity(hintOnly, idAxes("orbtr", "org-1", ""))
	hints["tenantId"] = "mutated-too"
	hints["orgId"] = "conflicting"
	if _, err := bridge.executeLocal(newPostRequest(exact), h, &structpb.Struct{}); err != nil {
		t.Fatalf("typed tenant+org must pass despite mutable conflicting hints: %v", err)
	}
	if calls != 1 {
		t.Fatalf("handler calls=%d, want 1", calls)
	}
}

// TestExecuteProxy_NilPolicy_FailsClosed — a gateway with no PresencePolicy
// MUST fail closed on a proxy handler that declares a scope. The old fail-OPEN
// carve-out (a thin gateway with nil platforms was allowed to forward a
// ScopeAllowlisted proxy unenforced) is deliberately gone: the proxy path now runs
// EnforceScope with the registry's policy exactly as the local path does, and a
// nil policy denies. A gateway that proxies scoped handlers must install a
// policy.
func TestExecuteProxy_NilPolicy_FailsClosed(t *testing.T) {
	for _, s := range []rpc.ScopeTag{rpc.ScopeAllowlisted, rpc.ScopePartition, rpc.ScopeWithinPartition} {
		reg := rpc.NewRegistry() // no SetPresencePolicy → nil policy
		h := rpc.Handler{
			Namespace: "test",
			Domain:    "rev081",
			Operation: "Op",
			Risk:      rpc.RiskRead,
			Request:   (*structpb.Struct)(nil),
			Response:  (*structpb.Struct)(nil),
			Scope:     s,
		}
		if err := reg.Register(h); err != nil {
			t.Fatalf("register %q: %v", s, err)
		}
		bridge := NewBridge(reg)
		stored, _ := reg.Get(h.FQN())
		_, err := bridge.executeProxy(newPostRequest(context.Background()), stored, &structpb.Struct{})
		if !errors.Is(err, rpc.ErrScopeDenied) {
			t.Fatalf("nil-policy gateway must 403 scoped proxy %q, got %v", s, err)
		}
	}
}

// TestExecuteProxy_Policy_PlatformSatisfied_ReachesMesh — with a policy that
// admits the allow-listed partition, a ScopeAllowlisted proxy passes scope enforcement
// and proceeds to mesh dispatch; the resulting error is a mesh/caller error,
// NOT ErrScopeDenied.
func TestExecuteProxy_Policy_PlatformSatisfied_ReachesMesh(t *testing.T) {
	reg := rpc.NewRegistry()
	reg.SetPresencePolicy(refPolicy("orbtr"))
	h := rpc.Handler{
		Namespace: "test",
		Domain:    "rev081",
		Operation: "Op",
		Risk:      rpc.RiskRead,
		Request:   (*structpb.Struct)(nil),
		Response:  (*structpb.Struct)(nil),
		Scope:     rpc.ScopeAllowlisted,
	}
	if err := reg.Register(h); err != nil {
		t.Fatalf("register: %v", err)
	}
	bridge := NewBridge(reg)
	stored, _ := reg.Get(h.FQN())

	ctx := rpc.WithAuthenticatedScopeIdentity(context.Background(), idAxes("orbtr", "", ""))
	_, err := bridge.executeProxy(newPostRequest(ctx), stored, &structpb.Struct{})
	if errors.Is(err, rpc.ErrScopeDenied) {
		t.Fatalf("policy-admitted platform tenant must pass scope on proxy path, got ErrScopeDenied")
	}
}

// TestExecuteProxy_ScopePartition_Denied — non-platform scopes ARE enforced
// on the proxy path so malformed callers fail before wasting mesh dispatch.
func TestExecuteProxy_ScopePartition_Denied(t *testing.T) {
	reg := rpc.NewRegistry()
	reg.SetPresencePolicy(refPolicy())
	h := rpc.Handler{
		Namespace: "test",
		Domain:    "rev081",
		Operation: "Op",
		Risk:      rpc.RiskRead,
		Request:   (*structpb.Struct)(nil),
		Response:  (*structpb.Struct)(nil),
		Scope:     rpc.ScopePartition,
	}
	if err := reg.Register(h); err != nil {
		t.Fatalf("register: %v", err)
	}
	bridge := NewBridge(reg)
	stored, _ := reg.Get(h.FQN())

	_, err := bridge.executeProxy(newPostRequest(context.Background()), stored, &structpb.Struct{})
	if !errors.Is(err, rpc.ErrScopeDenied) {
		t.Fatalf("expected ErrScopeDenied for missing tenant on proxy path, got %v", err)
	}
}

// TestExecuteLocal_WebhookSignature_MissingFields_4xx — handler with
// WebhookSignature whose request proto lacks payload/signature fields
// (or whose signature is missing) must fail closed with a 4xx wrapping
// ErrWebhookSignatureInvalid BEFORE the handler runs.
func TestExecuteLocal_WebhookSignature_MissingFields_4xx(t *testing.T) {
	// Algorithm registry: ensure our stub algo exists.
	rpc.RegisterWebhookVerifier("rev081-stub-noop", func(payload, sig, secret string, skew time.Duration) error {
		return nil
	})

	handlerCalled := false
	h := rpc.Handler{
		Namespace: "test",
		Domain:    "rev081wh",
		Operation: "Recv",
		Risk:      rpc.RiskInternal,
		Func: func(ctx context.Context, req proto.Message) (proto.Message, error) {
			handlerCalled = true
			return req, nil
		},
		Request:  (*structpb.Struct)(nil),
		Response: (*structpb.Struct)(nil),
		Scope:    rpc.ScopeNone,
		WebhookSignature: &rpc.WebhookSignatureConfig{
			Algorithm:      "rev081-stub-noop",
			SecretProvider: func() string { return "stub-secret" },
		},
	}
	reg := rpc.NewRegistry()
	if err := reg.Register(h); err != nil {
		t.Fatalf("register: %v", err)
	}
	bridge := NewBridge(reg)
	stored, _ := reg.Get(h.FQN())

	// structpb.Struct lacks `payload`+`signature` string fields, so the
	// pre-dispatch hook fails at field extraction with
	// ErrWebhookSignatureInvalid.
	_, err := bridge.executeLocal(newPostRequest(context.Background()), stored, &structpb.Struct{})
	if !errors.Is(err, rpc.ErrWebhookSignatureInvalid) {
		t.Fatalf("expected ErrWebhookSignatureInvalid, got %v", err)
	}
	if handlerCalled {
		t.Fatal("handler must NOT run when signature check fails")
	}
	var be *bridgeError
	if !errors.As(err, &be) || be.status != http.StatusUnauthorized {
		t.Fatalf("expected 401 bridgeError for signature failure, got %v", err)
	}
}

// TestClassifyHandlerStatus_WebhookErrors — symmetry check: webhook
// signature failures map to 401, not 500.
func TestClassifyHandlerStatus_WebhookErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"signature invalid", rpc.ErrWebhookSignatureInvalid, http.StatusUnauthorized},
		{"signature wrapped", &wrappedErr{rpc.ErrWebhookSignatureInvalid}, http.StatusUnauthorized},
		{"secret unset", rpc.ErrWebhookSecretUnset, http.StatusUnauthorized},
		{"scope denied", rpc.ErrScopeDenied, http.StatusForbidden},
	}
	for _, tc := range cases {
		if got := classifyHandlerStatus(tc.err); got != tc.want {
			t.Errorf("%s: got %d, want %d", tc.name, got, tc.want)
		}
	}
}

// wrappedErr satisfies errors.Is via Unwrap to mirror how registry
// wrapping produces fmt.Errorf("...: %w", sentinel) chains.
type wrappedErr struct{ inner error }

func (w *wrappedErr) Error() string { return "wrapped: " + w.inner.Error() }
func (w *wrappedErr) Unwrap() error { return w.inner }

// TestExecuteLocal_ScopeSubject_HandlerNeverRunsOnDenial — ensures the
// fail-closed gate actually prevents handler execution (no side effects
// on a denied request). Distinct from the status-code test.
func TestExecuteLocal_ScopeSubject_HandlerNeverRunsOnDenial(t *testing.T) {
	called := false
	h := rpc.Handler{
		Namespace: "test",
		Domain:    "rev081",
		Operation: "NoSide",
		Risk:      rpc.RiskInternal,
		Func: func(ctx context.Context, req proto.Message) (proto.Message, error) {
			called = true
			return req, nil
		},
		Request:  (*structpb.Struct)(nil),
		Response: (*structpb.Struct)(nil),
		Scope:    rpc.ScopeSubject,
	}
	reg := rpc.NewRegistry()
	if err := reg.Register(h); err != nil {
		t.Fatalf("register: %v", err)
	}
	stored, _ := reg.Get(h.FQN())
	bridge := NewBridge(reg)

	_, err := bridge.executeLocal(newPostRequest(context.Background()), stored, &structpb.Struct{})
	if err == nil {
		t.Fatal("expected denial")
	}
	if called {
		t.Fatal("handler must not run when scope is denied — side effects leaked")
	}
	// Sanity: the error text references the FQN so log correlation works.
	if !strings.Contains(err.Error(), "test.rev081.NoSide") {
		t.Errorf("expected FQN in error, got %q", err.Error())
	}
}
