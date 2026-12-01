/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package dispatch

import (
	"context"
	"testing"
)

func TestARequestCarriesThePayerItsContextRecords(t *testing.T) {
	req := buildRPCRequestCtx(WithPayer(context.Background(), "bp_7"), "test", "test.floor.Run", nil, 0)
	if got := req.Context[PayerKey]; got != "bp_7" {
		t.Errorf("the request's %s = %q, want the context's bp_7", PayerKey, got)
	}
	bare := buildRPCRequestCtx(context.Background(), "test", "test.floor.Run", nil, 0)
	if _, ok := bare.Context[PayerKey]; ok {
		t.Errorf("a request whose context records no payer carries %q", bare.Context[PayerKey])
	}
	both := buildRPCRequestCtx(WithClientAddress(WithPayer(context.Background(), "bp_7"), "192.0.2.1"), "test", "test.floor.Run", nil, 0)
	if both.Context[PayerKey] != "bp_7" || both.Context[ClientAddressKey] != "192.0.2.1" {
		t.Errorf("a request recording both carries payer %q and address %q, want bp_7 and 192.0.2.1",
			both.Context[PayerKey], both.Context[ClientAddressKey])
	}
}
