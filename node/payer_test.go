/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bbmumford/loom/node/handlers"
	"github.com/bbmumford/loom/pkg/dispatch"
	"github.com/bbmumford/loom/pkg/rpc"
	"google.golang.org/protobuf/proto"
)

// TestACallsPayerReachesTheNodeThatServesIt: a call through one node that
// forwards it reaches the executor with the payer the origin's context
// recorded, and a call recording none reaches it with none.
func TestACallsPayerReachesTheNodeThatServesIt(t *testing.T) {
	var seen atomic.Value
	h := rpc.Handler{
		Namespace: "test", Domain: "floor", Operation: "Run",
		Risk: rpc.RiskInternal,
		Func: func(ctx context.Context, req proto.Message) (proto.Message, error) {
			seen.Store(dispatch.Payer(ctx))
			return req, nil
		},
		Request:  (*localWebhookEvent)(nil),
		Response: (*localWebhookEvent)(nil),
		Scope:    rpc.ScopeNone,
	}
	source := rpc.NewRegistry()
	if err := source.Register(h); err != nil {
		t.Fatalf("Register: %v", err)
	}
	exported := handlers.NewHandlerRegistry()
	if err := source.ExportToHandlerRegistry(exported); err != nil {
		t.Fatalf("ExportToHandlerRegistry: %v", err)
	}
	caller := originOver(t, &freshForwarder{next: NewRPCServer(exported)})
	if _, err := caller.Call(dispatch.WithPayer(context.Background(), "bp_7"), "test.floor", "test.floor.Run", nil); err != nil {
		t.Fatalf("call: %v", err)
	}
	if got, _ := seen.Load().(string); got != "bp_7" {
		t.Errorf("the executor saw payer %q, want the origin's bp_7", got)
	}
	if _, err := caller.Call(context.Background(), "test.floor", "test.floor.Run", nil); err != nil {
		t.Fatalf("call: %v", err)
	}
	if got, _ := seen.Load().(string); got != "" {
		t.Errorf("a call recording no payer reached the executor with payer %q", got)
	}
}

// payerStreamProbe is a stream handler any caller may reach: it sends its
// opener the payer its context carries, then ends.
type payerStreamProbe struct{ typedPrincipalProbe }

func (*payerStreamProbe) Name() string          { return "orbtr.test.StreamPayer" }
func (*payerStreamProbe) Scope() handlers.Scope { return handlers.ScopeNone }
func (*payerStreamProbe) HandleStream(ctx context.Context, stream handlers.MessageStream) error {
	return stream.Send([]byte("payer=" + dispatch.Payer(ctx)))
}

// TestAStreamsPayerReachesItsHandlerOverTheMesh: a handler stream that
// HWPCaller.OpenNodeStream opens to a node reaches its handler with the payer
// the opener's context recorded, as a call reaches its executor with it.
func TestAStreamsPayerReachesItsHandlerOverTheMesh(t *testing.T) {
	registry := handlers.NewHandlerRegistry()
	registry.SetPresencePolicy(typedPrincipalScopePolicy())
	if err := registry.RegisterStream(&payerStreamProbe{}); err != nil {
		t.Fatalf("RegisterStream: %v", err)
	}
	session := openStreamSession{oneStreamSession{server: NewRPCServer(registry), partition: "orbtr"}}
	caller := dispatch.NewHWPCaller(&nodeStreamFinder{oneHopFinder: oneHopFinder{session: session}, node: session})
	defer caller.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stream, err := caller.OpenNodeStream(dispatch.WithPayer(ctx, "bp_9"), testNodeIDB, "orbtr.test", "orbtr.test.StreamPayer")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		if err := stream.Close(); err != nil {
			t.Errorf("stream.Close: %v", err)
		}
	}()
	got, err := stream.Recv(ctx)
	if err != nil {
		t.Fatalf("recv: %v", err)
	}
	if string(got) != "payer=bp_9" {
		t.Errorf("the stream's handler saw %q, want the opener's payer=bp_9", got)
	}
}
