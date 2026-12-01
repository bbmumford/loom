/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package dispatch

import "context"

// PayerKey is the RPCRequest.Context entry that carries the payer the edge
// resolved for a call to every node the call reaches. buildRPCRequestCtx writes
// it from Payer, and the receiving node's server lifts it back (node.withPayer),
// so a limit priced by the account a call is charged to reads, at every node
// behind the edge, the account the edge charged.
const PayerKey = "payer"

type payerContextKey struct{}

// WithPayer records payer as the account the request ctx belongs to is charged
// to, as the edge resolved it for the sealed caller; a receiving node records it
// from the request the sending node carried. It grants nothing: a reader takes
// it only as an account of the sealed caller's own partition.
func WithPayer(ctx context.Context, payer string) context.Context {
	return context.WithValue(ctx, payerContextKey{}, payer)
}

// Payer is the payer WithPayer recorded on ctx, "" when none was.
func Payer(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	payer, _ := ctx.Value(payerContextKey{}).(string)
	return payer
}
