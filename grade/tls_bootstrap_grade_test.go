/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package grade

import (
	"testing"

	aether "github.com/ORBTR/aether"
)

// The TLS bootstrap grades C from its own capabilities (reliable, no native
// mux), as WebSocket and TCP do, so a session registered as ProtoTLS is graded
// as the transport design's table grades it.
func TestTheTLSBootstrapGradesC(t *testing.T) {
	for _, p := range []aether.Protocol{aether.ProtoTLS, aether.ProtoWebSocket, aether.ProtoTCP} {
		if g := ProtocolGrade(p); g != GradeC {
			t.Errorf("ProtocolGrade(%v) = %v, want C", p, g)
		}
	}
}
