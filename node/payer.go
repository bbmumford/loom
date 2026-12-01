/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package node

import (
	"context"

	"github.com/ORBTR/aether/rpc/pb"
	"github.com/bbmumford/loom/pkg/dispatch"
)

// withPayer lifts the payer the sending node carried in req (dispatch.PayerKey)
// onto ctx as dispatch.Payer. handleRequest and serveHandlerStream call it
// beside withClientAddress, after binding the principal, so a unary handler or
// a stream handler here, and every call it makes onward, is charged to the
// account the edge charged. It grants nothing: a reader takes it only as an
// account of the sealed caller's partition.
func withPayer(ctx context.Context, req *pb.RPCRequest) context.Context {
	return dispatch.WithPayer(ctx, req.GetContext()[dispatch.PayerKey])
}
