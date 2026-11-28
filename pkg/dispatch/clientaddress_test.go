/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package dispatch

import (
	"context"
	"testing"
)

func TestARequestCarriesTheClientAddressItsContextRecords(t *testing.T) {
	req := buildRPCRequestCtx(WithClientAddress(context.Background(), "192.0.2.1"), "test", "test.floor.Run", nil, 0)
	if got := req.Context[ClientAddressKey]; got != "192.0.2.1" {
		t.Errorf("the request's %s = %q, want the context's 192.0.2.1", ClientAddressKey, got)
	}
	bare := buildRPCRequestCtx(context.Background(), "test", "test.floor.Run", nil, 0)
	if _, ok := bare.Context[ClientAddressKey]; ok {
		t.Errorf("a request whose context records no client address carries %q", bare.Context[ClientAddressKey])
	}
	if got := ClientAddress(WithClientAddress(context.Background(), "")); got != "" {
		t.Errorf("an empty address recorded = %q, want none", got)
	}
}
