package kv

import (
	"testing"

	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
)

// applyReservedOpcode dispatches on the first byte, so two features sharing a
// value would route committed entries to the wrong apply path. Branches that
// assign opcodes independently collide silently at merge time; this pins them.
func TestKVFSMReservedOpcodesAreDistinct(t *testing.T) {
	t.Parallel()

	opcodes := map[string]byte{
		"v4 source retirement":    raftengine.RetireV4SourceBracketOpcode,
		"mvcc history":            raftEncodeMVCCHistory,
		"mvcc activation":         raftEncodeMVCCActivation,
		"mvcc promotion":          raftEncodeMVCCPromotion,
		"mvcc learner completion": raftEncodeMVCCLearnerCompletion,
		"single":                  raftEncodeSingle,
		"batch":                   raftEncodeBatch,
		"hlc lease":               raftEncodeHLCLease,
		"migration import":        raftEncodeMigrationImport,
		"migration promote":       raftEncodeMigrationPromote,
		"migration retire":        raftEncodeMigrationRetire,
		"migration cleanup":       raftEncodeMigrationCleanup,
		"backup":                  raftEncodeBackup,
		"read watermark":          raftEncodeWatermarkAdvance,
		"target readiness":        raftEncodeTargetReadiness,
		"replicated backup":       raftEncodeReplicatedBackup,
		"commit-ts fence":         raftEncodeCommitTSFenceActivation,
		"two-group prepare":       raftEncodeTwoGroupPrepare,
		"two-group terminal":      raftEncodeTwoGroupTerminal,
		"ttl-inline capability":   raftEncodeTTLInlineCapability,
	}
	owner := make(map[byte]string, len(opcodes))
	require.Equal(t, byte(0x67), raftengine.RetireV4SourceBracketOpcode)
	require.Equal(t, byte(7), raftengine.RetireV4SourceBracketOpcode&7, "invalid bare protobuf wire type")
	for name, op := range opcodes {
		require.Falsef(t, op >= fsmwire.OpEncryptionMin && op <= fsmwire.OpEncryptionMax,
			"%s opcode 0x%02x is inside the encryption range", name, op)
		if prev, dup := owner[op]; dup {
			t.Fatalf("%s and %s share opcode 0x%02x", prev, name, op)
		}
		owner[op] = name
	}
	require.NotEqual(t, byte(0x1f), raftEncodeCommitTSFenceActivation,
		"the guarded bootstrap control prefix must not dispatch as a legacy opcode")
	require.Equal(t, byte(6), raftEncodeTwoGroupTerminal&7,
		"the terminal prefix must be invalid as a bare protobuf Request")
}
