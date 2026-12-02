/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */
package node

import (
	"encoding/json"
	"net/http"

	"github.com/bbmumford/weft"
)

// SnapshotHandler returns an HTTP handler that serves the latest anchor snapshot.
func (rt *Runtime) SnapshotHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// 1. Rate Limiting (Token Bucket), keyed on the client address the
		// connection or the trusted edge proved.
		client := weft.DefaultClientIP(r)
		if !rt.checkSnapshotRateLimit(client) {
			noteSnapshotRequest(client, "refused: rate limited", nil)
			http.Error(w, "Rate limit exceeded", http.StatusTooManyRequests)
			return
		}

		// 2. Authentication (Network Key HMAC)
		// Requires possession of the shared Network Key to access topology
		authHeader := r.Header.Get("X-Mesh-Auth")
		if authHeader == "" {
			noteSnapshotRequest(client, "refused: no auth token", nil)
			http.Error(w, "Unauthorized: Missing auth token", http.StatusUnauthorized)
			return
		}

		if !rt.verifyAuthToken(authHeader) {
			noteSnapshotRequest(client, "refused: invalid auth token", nil)
			http.Error(w, "Unauthorized: Invalid auth token", http.StatusUnauthorized)
			return
		}

		snapshot := rt.GetLatestSnapshot()
		if snapshot == nil {
			noteSnapshotRequest(client, "refused: no snapshot yet", nil)
			http.Error(w, "Snapshot not available", http.StatusServiceUnavailable)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(snapshot); err != nil {
			noteSnapshotRequest(client, "failed to encode", err)
			http.Error(w, "Failed to encode snapshot", http.StatusInternalServerError)
			return
		}
		noteSnapshotRequest(client, "served", nil)
	}
}

// noteSnapshotRequest logs a snapshot request's outcome through
// mesh.node.http. Its parameters are typed, so a caller passes nothing that
// allocates while the namespace is off.
func noteSnapshotRequest(client, outcome string, err error) {
	if dbgHTTP.Enabled() {
		if err != nil {
			dbgHTTP.Printf("snapshot request from %s %s: %v", client, outcome, err)
		} else {
			dbgHTTP.Printf("snapshot request from %s %s", client, outcome)
		}
	}
}
