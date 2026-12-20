package raftengine

import "bytes"

// RouteScopedMigrationFrame separates V4 activation from legacy migration.
const RouteScopedMigrationFrame = "\x06MVI\x04"

func IsRouteScopedMigrationActivationFrame(payload []byte) bool {
	return len(payload) > len(RouteScopedMigrationFrame) && bytes.HasPrefix(payload, []byte(RouteScopedMigrationFrame))
}
