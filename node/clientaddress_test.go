/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/ORBTR/aether/rpc/pb"
	"github.com/bbmumford/loom/node/handlers"
	"github.com/bbmumford/loom/pkg/dispatch"
	"github.com/bbmumford/loom/pkg/rpc"
	"google.golang.org/protobuf/proto"
)

// freshForwarder hands a forwarded request to next on a context of its own, so
// what next sees came over the wire and nothing else.
type freshForwarder struct{ next *RPCServer }

func (f *freshForwarder) Forward(_ context.Context, req *pb.RPCRequest) (*pb.RPCResponse, error) {
	return f.next.handleRequest(context.Background(), req), nil
}

// TestAnUnprovedCallsClientAddressReachesTheNodeThatServesIt: a call carrying
// no principal, through one node that forwards it, reaches the executor with the
// client address the origin's context recorded.
func TestAnUnprovedCallsClientAddressReachesTheNodeThatServesIt(t *testing.T) {
	var seen atomic.Value
	h := rpc.Handler{
		Namespace: "test", Domain: "floor", Operation: "Run",
		Func: func(ctx context.Context, req proto.Message) (proto.Message, error) {
			seen.Store(dispatch.ClientAddress(ctx))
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
	if _, err := caller.Call(dispatch.WithClientAddress(context.Background(), "192.0.2.1"), "test.floor", "test.floor.Run", nil); err != nil {
		t.Fatalf("call: %v", err)
	}
	if got, _ := seen.Load().(string); got != "192.0.2.1" {
		t.Errorf("the executor saw client address %q, want the origin's 192.0.2.1", got)
	}
}
