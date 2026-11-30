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

// withClientAddress lifts the client address the sending node carried in req
// (dispatch.ClientAddressKey) onto ctx as dispatch.ClientAddress, for a request
// with a sealed principal and one without alike, since the address authorises
// nothing. handleRequest and serveHandlerStream call it after binding the
// principal, so a unary handler or a stream handler here, and every call it
// makes onward, sees the address of the visitor the edge served.
func withClientAddress(ctx context.Context, req *pb.RPCRequest) context.Context {
	return dispatch.WithClientAddress(ctx, req.GetContext()[dispatch.ClientAddressKey])
}
