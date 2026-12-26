package store

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

func TestMVCCStartupReplayRecordCodec(t *testing.T) {
	parent := t.TempDir()
	s := &pebbleStore{dir: filepath.Join(parent, "fsm.db")}
	recordPath := filepath.Join(parent, startupReplayRecordName(s.dir))
	rapid.Check(t, func(t *rapid.T) {
		writeRecord := func(r mvccStartupReplayRecord) {
			body, err := json.Marshal(r)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(recordPath, body, 0o600))
		}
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
		writeRecord(record)
		got, err := s.readStartupReplayRecord()
		require.NoError(t, err)
		require.Equal(t, &record, got)
		if !record.Committed {
			// The authenticated WAL receipt precedes recovery of the configuration index.
			receipt := cut
			receipt.Activation.ConfigurationIndex = 0
			require.ErrorContains(t, s.CheckMVCCStartupReplay(t.Context(), receipt), "unfinished MVCC migration requires the pinned v1 binary")
		}

		unscoped := record
		unscoped.Stage = filepath.Join("other", stage)
		unscoped.Format.ReplayGeneration = unscoped.Stage
		writeRecord(unscoped)
		_, err = s.readStartupReplayRecord()
		require.ErrorContains(t, err, "invalid MVCC startup replay record scope")

		wrongCut := record
		wrongCut.Format.Cut.AppliedIndex--
		writeRecord(wrongCut)
		_, err = s.readStartupReplayRecord()
		require.ErrorContains(t, err, "invalid MVCC startup replay record scope")

		require.NoError(t, os.WriteFile(recordPath, []byte("{"), 0o600))
		_, err = s.readStartupReplayRecord()
		require.ErrorContains(t, err, "decode MVCC startup replay record")
	})
}
