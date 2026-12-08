/*
 * Copyright (c) 2026 Brandon Miller-Mumford.
 * Licensed under the MIT License; see LICENSE.
 */

package gossip

import "sync/atomic"

// Process-wide driver registry. The Runtime constructs the
// reconciliation and snapshot drivers once at boot (a single codec +
// store pair binds the entire node's gossip stack) and parks them
// here so every per-connection responder can hand the same drivers to
// its Engine via WithReconcile / WithSnapshot.
//
// Atomic.Value is used instead of a mutex because the registry is
// write-once-on-startup and read on every gossip responder spin-up —
// the tens-of-microseconds-per-spin-up cost matters more than the
// startup ergonomics of a mutex, especially under reconnect storms.
var (
	sharedReconcileDriver atomic.Value // *ReconcileDriver
	sharedSnapshotDriver  atomic.Value // *SnapshotDriver
)

// SetReconcileDriver registers the process-wide reconciliation
// driver. Pass nil to clear (used in tests). Idempotent — later calls
// override earlier ones.
func SetReconcileDriver(d *ReconcileDriver) {
	if d == nil {
		sharedReconcileDriver.Store((*ReconcileDriver)(nil))
		return
	}
	sharedReconcileDriver.Store(d)
}

// SharedReconcileDriver returns the registered driver or nil if none has
// been wired. Callers that pass the result to WithReconcile
// MUST guard nil — WithReconcile(nil) leaves the engine without a G4
// handler, which matches the no-driver-no-handler contract.
func SharedReconcileDriver() *ReconcileDriver {
	v := sharedReconcileDriver.Load()
	if v == nil {
		return nil
	}
	d, _ := v.(*ReconcileDriver)
	return d
}

// SetSnapshotDriver registers the process-wide G6 snapshot driver.
func SetSnapshotDriver(d *SnapshotDriver) {
	if d == nil {
		sharedSnapshotDriver.Store((*SnapshotDriver)(nil))
		return
	}
	sharedSnapshotDriver.Store(d)
}

// SharedSnapshotDriver returns the registered driver or nil.
func SharedSnapshotDriver() *SnapshotDriver {
	v := sharedSnapshotDriver.Load()
	if v == nil {
		return nil
	}
	d, _ := v.(*SnapshotDriver)
	return d
}
