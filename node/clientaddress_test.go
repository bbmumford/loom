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

	"github.com/ORBTR/aether"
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
		Risk: rpc.RiskInternal,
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

// addressStreamProbe is a stream handler any caller may reach: it sends its
// opener the client address its context carries, then ends.
type addressStreamProbe struct{ typedPrincipalProbe }

func (*addressStreamProbe) Name() string          { return "orbtr.test.StreamAddress" }
func (*addressStreamProbe) Scope() handlers.Scope { return handlers.ScopeNone }
func (*addressStreamProbe) HandleStream(ctx context.Context, stream handlers.MessageStream) error {
	return stream.Send([]byte("address=" + dispatch.ClientAddress(ctx)))
}

// openStreamSession is oneStreamSession reporting itself open, as
// HWPCaller.OpenNodeStream asks of the session it finds for a node.
type openStreamSession struct{ oneStreamSession }

func (openStreamSession) IsClosed() bool { return false }

// nodeStreamFinder names node as every node's session, so a stream
// HWPCaller.OpenNodeStream opens is served by node's server.
type nodeStreamFinder struct {
	oneHopFinder
	node aether.Session
}

func (f *nodeStreamFinder) MeshSessionForNode(string) (aether.Session, bool) { return f.node, true }

// TestAStreamsClientAddressReachesItsHandlerOverTheMesh: a handler stream that
// HWPCaller.OpenNodeStream opens to a node, carrying no principal, reaches its
// handler with the client address the opener's context recorded, as an unproved
// call reaches its executor with it.
func TestAStreamsClientAddressReachesItsHandlerOverTheMesh(t *testing.T) {
	registry := handlers.NewHandlerRegistry()
	registry.SetPresencePolicy(typedPrincipalScopePolicy())
	if err := registry.RegisterStream(&addressStreamProbe{}); err != nil {
		t.Fatalf("RegisterStream: %v", err)
	}
	session := openStreamSession{oneStreamSession{server: NewRPCServer(registry), partition: "orbtr"}}
	caller := dispatch.NewHWPCaller(&nodeStreamFinder{oneHopFinder: oneHopFinder{session: session}, node: session})
	defer caller.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stream, err := caller.OpenNodeStream(dispatch.WithClientAddress(ctx, "192.0.2.7"), testNodeIDB, "orbtr.test", "orbtr.test.StreamAddress")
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
	if string(got) != "address=192.0.2.7" {
		t.Errorf("the stream's handler saw %q, want the opener's address=192.0.2.7", got)
	}
}
