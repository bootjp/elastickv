package store

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestMVCCStartupReplayRecordCodec(t *testing.T) {
	parent := t.TempDir()
	pin, err := pinPebbleParent(parent)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pin.close()) })
	s := &pebbleStore{dir: filepath.Join(pin.path, "fsm.db"), parent: pin}
	recordPath := filepath.Join(parent, startupReplayRecordName(s.dir))
	rapid.Check(t, func(t *rapid.T) {
		cut := startupMigrationCutFixture()
		cut.Commit = rapid.Uint64Range(cut.Activation.Index, ^uint64(0)).Draw(t, "commit")
		cut.WALDigest[1] = rapid.Byte().Draw(t, "WAL digest byte")
		generation := rapid.Uint64().Draw(t, "generation")
		stage := startupReplayStagePrefix(s.dir) + strconv.FormatUint(generation, 16)
		record := mvccStartupReplayRecord{
			Version: 1, Committed: rapid.Bool().Draw(t, "committed"), Stage: stage,
			SourceIndex:      rapid.Uint64Range(0, cut.Activation.Index-1).Draw(t, "source index"),
			SourceGeneration: [32]byte{1, rapid.Byte().Draw(t, "source generation byte")}, Cut: cut,
			Format: MemComparableMigrationResult{
				Format: mvccV2Comparer.Name, ReplayGeneration: stage, ReplayActivation: cut.Activation.Index,
				Cut: MemComparableMigrationCut{AppliedIndex: cut.Commit, RaftDigest: hex.EncodeToString(cut.WALDigest[:])},
			},
		}
		require.NoError(t, s.writeStartupReplayRecord(record))
		got, err := s.readStartupReplayRecord()
		require.NoError(t, err)
		require.Equal(t, &record, got)

		unscoped := record
		unscoped.Stage = filepath.Join("other", stage)
		unscoped.Format.ReplayGeneration = unscoped.Stage
		require.NoError(t, s.writeStartupReplayRecord(unscoped))
		_, err = s.readStartupReplayRecord()
		require.ErrorContains(t, err, "invalid MVCC startup replay record scope")

		wrongCut := record
		wrongCut.Format.Cut.AppliedIndex--
		require.NoError(t, s.writeStartupReplayRecord(wrongCut))
		_, err = s.readStartupReplayRecord()
		require.ErrorContains(t, err, "invalid MVCC startup replay record scope")

		require.NoError(t, os.WriteFile(recordPath, []byte("{"), mvccMigrationRecordMode))
		_, err = s.readStartupReplayRecord()
		require.ErrorContains(t, err, "decode MVCC startup replay record")
	})
}
