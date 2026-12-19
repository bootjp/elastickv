package raftengine

import "bytes"

// RouteScopedMigrationFrame separates V4 activation from legacy migration.
const RouteScopedMigrationFrame = "\x06MVI\x04"

// GenerationOnePhaseFrame uses a reserved opcode so readers that do not
// recognize the frame halt instead of applying it as a legacy request.
const GenerationOnePhaseFrame = "\x06OCC\x04"

func IsGenerationOnePhaseFrame(payload []byte) bool {
	return bytes.HasPrefix(payload, []byte(GenerationOnePhaseFrame))
}

func IsRouteScopedMigrationActivationFrame(payload []byte) bool {
	return len(payload) > len(RouteScopedMigrationFrame) && bytes.HasPrefix(payload, []byte(RouteScopedMigrationFrame))
}
