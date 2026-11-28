/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package dispatch

import "context"

// ClientAddressKey is the RPCRequest.Context entry that carries the client
// address the edge verified to every node the call reaches. buildRPCRequestCtx
// writes it from ClientAddress, and the receiving node's server lifts it back
// (node.withClientAddress), so a rate limit keyed by client address charges the
// same visitor at the edge that served the request and at every node behind it.
const ClientAddressKey = "clientAddress"

type clientAddressContextKey struct{}

// WithClientAddress records address as the client address of the request ctx
// belongs to. The edge writes it from the address its trusted-proxy rule
// verified, never from a header taken as given, and a receiving node writes it
// from the request the sending node carried. It authorises nothing: rate limits
// key on it so that callers who proved no identity keep a bucket each.
func WithClientAddress(ctx context.Context, address string) context.Context {
	return context.WithValue(ctx, clientAddressContextKey{}, address)
}

// ClientAddress is the client address WithClientAddress recorded on ctx, "" when
// none was.
func ClientAddress(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	address, _ := ctx.Value(clientAddressContextKey{}).(string)
	return address
}
