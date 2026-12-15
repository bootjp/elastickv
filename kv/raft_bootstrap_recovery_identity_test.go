package kv

import (
	"context"
	"encoding/binary"
	"math"
	"path/filepath"
	"slices"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type readerFloorRows map[string][]byte

func (rows readerFloorRows) ReadRaftControlMetadata(_ context.Context, key []byte) ([]byte, error) {
	if raw, ok := rows[string(key)]; ok {
		return raw, nil
	}
	return nil, store.ErrKeyNotFound
}

func TestGenerationOnePolicyReaderFloor(t *testing.T) {
	_, prepared, _ := activationApplyFixture(t)
	baseline := prepared.Probe.BaselineContext
	initial, err := raftbootstrap.InitialActivationPolicy(baseline, 11)
	require.NoError(t, err)
	epoch := binary.BigEndian.AppendUint64([]byte{1}, 1)
	for _, tc := range []struct {
		name   string
		floor  uint32
		marker []byte
		valid  bool
	}{
		{"original", 1, nil, true},
		{"legacy identity", 1, []byte{1}, true},
		{"retirement", 2, []byte{2}, true},
		{"adoption", 3, []byte{3}, true},
		{"missing retirement", 2, nil, false},
		{"missing adoption", 3, nil, false},
		{"downgraded policy", 1, []byte{2}, false},
		{"later marker", 2, []byte{3}, false},
		{"earlier marker", 3, []byte{2}, false},
		{"invalid marker", 3, []byte{3, 0}, false},
		{"unsupported marker", 3, []byte{4}, false},
		{"unsupported floor", 4, []byte{3}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := readerFloorRows{}
			if tc.marker != nil {
				rows[string(migrationVersionIdentityKey)] = tc.marker
			}
			if tc.floor == raftbootstrap.PolicyAdoptionVersion {
				rows["version-adoption/v1"] = epoch
			}
			live := initial
			live.Version = tc.floor
			check := func(cut uint64) error {
				return validateCheckpointPolicy(t.Context(), rows, prepared, live, cut, nil)
			}
			if !tc.valid {
				require.ErrorIs(t, check(13), raftbootstrap.ErrInconsistent)
				return
			}
			require.NoError(t, check(13))
			if live.Version != raftbootstrap.PolicyVersion {
				require.ErrorIs(t, check(live.ActivationIndex), raftbootstrap.ErrInconsistent)
				require.ErrorIs(t, check(live.ActivationIndex+1), raftbootstrap.ErrInconsistent)
				require.ErrorIs(t, ValidateInitialActivationPolicy(baseline, live), raftbootstrap.ErrInconsistent)
			} else {
				require.NoError(t, check(live.ActivationIndex+1))
			}
			live.Configuration.Members = slices.Clone(live.Configuration.Members)
			live.Configuration.Members[0].Address += "-altered"
			require.ErrorIs(t, check(13), raftbootstrap.ErrInconsistent)
		})
	}
}

func TestGenerationOneAdoptionEpochAtCut(t *testing.T) {
	_, prepared, _ := activationApplyFixture(t)
	policy, err := raftbootstrap.InitialActivationPolicy(prepared.Probe.BaselineContext, 11)
	require.NoError(t, err)
	policy.Version = raftbootstrap.PolicyAdoptionVersion
	const key = "version-adoption/v1"
	rows := readerFloorRows{string(migrationVersionIdentityKey): {3}}
	validate := func(reader BootstrapMetadataReader, cut uint64) error {
		return validateCheckpointPolicy(t.Context(), reader, prepared, policy, cut, nil)
	}
	require.ErrorIs(t, validate(rows, 13), raftbootstrap.ErrInconsistent)
	for _, raw := range [][]byte{{}, {1}, binary.BigEndian.AppendUint64([]byte{2}, 1), binary.BigEndian.AppendUint64([]byte{1}, 0)} {
		rows[key] = raw
		require.ErrorIs(t, validate(rows, 13), raftbootstrap.ErrInconsistent)
	}
	for _, advanced := range []uint64{2, math.MaxUint64} {
		rows[key] = binary.BigEndian.AppendUint64([]byte{1}, advanced)
		require.ErrorIs(t, validate(rows, 13), raftbootstrap.ErrInconsistent)
		require.ErrorIs(t, ValidateRecoveredGenerationOnePolicy(t.Context(), rows, prepared.Probe.BaselineContext, policy, 12, false), raftbootstrap.ErrInconsistent)
	}
	for _, available := range []uint64{2, 3, 100, math.MaxUint64 - 12} {
		for _, published := range []bool{false, true} {
			cut := policy.ActivationIndex + available
			if published {
				cut++
			}
			check := func(epoch uint64) error {
				rows[key] = binary.BigEndian.AppendUint64([]byte{1}, epoch)
				return ValidateRecoveredGenerationOnePolicy(t.Context(), rows, prepared.Probe.BaselineContext, policy, cut, published)
			}
			require.NoError(t, check(available))
			require.ErrorIs(t, check(available+1), raftbootstrap.ErrInconsistent)
		}
	}
	rows[key] = binary.BigEndian.AppendUint64([]byte{1}, 2)
	proof := &checkpointProofReader{BootstrapMetadataReader: rows, rows: make(map[string][]byte)}
	require.NoError(t, validate(proof, 14))
	checkpoint := slotCheckpoint{rows: proof.rows}
	readBody := func(key []byte) ([]byte, error) { return rows.ReadRaftControlMetadata(t.Context(), key) }
	require.NoError(t, checkpoint.verifyProofRows(readBody))
	rows[key] = binary.BigEndian.AppendUint64([]byte{1}, 1)
	require.ErrorIs(t, checkpoint.verifyProofRows(readBody), raftbootstrap.ErrInconsistent)

	for _, floor := range []byte{1, 2} {
		policy.Version = uint32(floor)
		rows[string(migrationVersionIdentityKey)] = []byte{floor}
		for _, unexpected := range [][]byte{{}, binary.BigEndian.AppendUint64([]byte{1}, 1)} {
			rows[key] = unexpected
			require.ErrorIs(t, validate(rows, 13), raftbootstrap.ErrInconsistent)
		}
	}
}

func TestRecoveredUnpublishedReaderFloor(t *testing.T) {
	for _, tc := range []struct {
		name  string
		frame string
		floor uint32
	}{
		{"retirement", raftengine.RetirementMigrationVersionIdentityFrame, raftbootstrap.PolicyRetirementVersion},
		{"adoption", raftengine.MigrationVersionIdentityFrame, raftbootstrap.PolicyAdoptionVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "fsm.db")
			st, err := store.NewPebbleStore(path)
			require.NoError(t, err)
			command, prepared, native := activationApplyFixture(t)
			id := native.Identity
			require.NoError(t, StagePreparedBootstrapActivation(t.Context(), activationMetadata(t, st), id, prepared))
			f := activationFSM(t, st, id, native)
			receipt := requireActivationReceipt(t, activationApply(t, f, command, 11))
			f.SetApplyIndex(12)
			require.Nil(t, f.Apply([]byte(tc.frame)))
			require.NoError(t, st.Close())

			st, err = store.NewPebbleStore(path)
			require.NoError(t, err)
			defer st.Close()
			rows := activationMetadata(t, st)
			policy, err := LoadAppliedBootstrapPolicy(t.Context(), st, id, 12)
			require.NoError(t, err)
			require.Equal(t, tc.floor, policy.Version)
			require.NoError(t, ValidateRecoveredActivationReceipt(t.Context(), rows, prepared, 11, receipt.Entry))
			pub, err := ReadSlotPublication(t.Context(), rows, id)
			require.ErrorIs(t, err, store.ErrKeyNotFound)
			require.NoError(t, ValidateRecoveredGenerationOnePolicy(t.Context(), rows, prepared.Probe.BaselineContext, policy, 12, pub.Proof != nil))
			require.ErrorIs(t, ValidateRecoveredGenerationOnePolicy(t.Context(), rows, prepared.Probe.BaselineContext, policy, 11, false), raftbootstrap.ErrInconsistent)
			require.ErrorIs(t, ValidateGenerationOnePolicy(t.Context(), rows, prepared.Probe.BaselineContext, policy, 12), raftbootstrap.ErrInconsistent)
			_, err = bootstrapCheckpointRows(st, id, 12, prepared.ManifestDigest, nil)
			require.ErrorIs(t, err, raftengine.ErrSnapshotDeferred)
		})
	}
}

type imageReceiptReader struct {
	store.RaftControlMetadataStore
	raw []byte
}

func (r imageReceiptReader) ReadRaftControlMetadata(context.Context, []byte) ([]byte, error) {
	return r.raw, nil
}

func TestRecoveredActivationRejectsForgedEntry(t *testing.T) {
	for _, mutate := range []string{"term", "digest", "reader floor digest", "policy activation index"} {
		t.Run(mutate, func(t *testing.T) {
			st := guardedNewApplyStores()[0].new(t)
			command, prepared, proof := activationApplyFixture(t)
			metadata := activationMetadata(t, st)
			require.NoError(t, StagePreparedBootstrapActivation(t.Context(), metadata, proof.Identity, prepared))
			receipt := requireActivationReceipt(t, activationApply(t, activationFSM(t, st, proof.Identity, proof), command, 11))
			canonical := receipt.Entry
			index := canonical.Index
			switch mutate {
			case "term":
				receipt.Entry.Term--
			case "digest":
				receipt.Entry.Digest[0] ^= 1
			case "reader floor digest":
				live, err := raftbootstrap.InitialActivationPolicy(prepared.Probe.BaselineContext, index)
				require.NoError(t, err)
				live.Version = raftbootstrap.PolicyAdoptionVersion
				receipt.PolicyDigest, err = raftbootstrap.PolicyDigest(live)
				require.NoError(t, err)
			case "policy activation index":
				index++
			}
			raw, err := raftbootstrap.EncodeActivationReceipt(receipt)
			require.NoError(t, err)
			require.ErrorIs(t, ValidateRecoveredActivationReceipt(t.Context(), imageReceiptReader{metadata, raw}, prepared, index, canonical), raftbootstrap.ErrInconsistent)
		})
	}
}
