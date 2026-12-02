package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/backup"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestRunInternalRecordGCDryRun(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "0000000000000040.fsm")
	snapshot := binary.BigEndian.AppendUint64([]byte(backup.FSMSnapshotHeaderV1), 0)
	snapshot = append(snapshot, internalRecordGCSnapshot(t)...)
	checksum := crc32.Checksum(snapshot, crc32.MakeTable(crc32.Castagnoli))
	mustWriteFSM(t, path, binary.BigEndian.AppendUint32(snapshot, checksum))
	original, err := os.ReadFile(path)
	require.NoError(t, err)

	dump := filepath.Join(t.TempDir(), "unused")
	var output bytes.Buffer
	require.NoError(t, run([]string{
		"--input", path, "--internal-record-gc-dry-run", "--group-id", "7", "--output", dump,
	}, io.Discard, &output))

	var result struct {
		Input         string `json:"input"`
		GroupID       uint64 `json:"group_id"`
		SnapshotIndex uint64 `json:"snapshot_index"`
		backup.InternalRecordGCReport
	}
	require.NoError(t, json.Unmarshal(output.Bytes(), &result))
	require.Equal(t, path, result.Input)
	require.EqualValues(t, 7, result.GroupID)
	require.EqualValues(t, 64, result.SnapshotIndex)
	require.EqualValues(t, 3, result.LastCommitTS)
	require.Zero(t, result.EligibleRecords)
	require.Zero(t, result.EstimatedReclaimableBytes)
	require.Len(t, result.Kinds, 5)
	require.EqualValues(t, 1, result.Kinds[0].Retained[0].Records)
	require.EqualValues(t, 1, result.Kinds[1].ObservedRecords)
	require.EqualValues(t, len("!txn|int|orphan")+18, result.Kinds[1].Retained[0].LogicalBytes)
	require.EqualValues(t, 1, result.Kinds[2].Retained[0].Records)
	require.EqualValues(t, 1, result.Kinds[3].Retained[0].Records)
	require.EqualValues(t, 1, result.Kinds[3].Retained[1].Records)
	fences := result.Kinds[4]
	require.EqualValues(t, 4, fences.ObservedRecords)
	require.EqualValues(t, 2, fences.SupersededVersions)
	require.EqualValues(t, 1, fences.LatestTombstones)
	require.EqualValues(t, 4, fences.Retained[0].Records)
	require.EqualValues(t, len("!redis|txn-wide-hash|h")+len("!redis|txn-wide-set|s")+len("!redis|txn-wide-list|l")+len("!redis|txn-wide-zset|z"), fences.Retained[0].LogicalBytes)
	require.NoFileExists(t, dump)
	require.NoDirExists(t, dump)
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, original, after)

	// The valid body with a corrupt footer must never emit a partial report.
	original[len(original)-1] ^= 0xff
	require.NoError(t, os.WriteFile(path, original, 0o600))
	output.Reset()
	require.ErrorIs(t, run([]string{"--input", path, "--internal-record-gc-dry-run"}, io.Discard, &output), backup.ErrSnapshotFooterMismatch)
	require.Empty(t, output.String())
}

func internalRecordGCSnapshot(t *testing.T) []byte {
	t.Helper()
	st, err := store.NewPebbleStore(filepath.Join(t.TempDir(), "fsm.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	commitKey := binary.BigEndian.AppendUint64([]byte("!txn|cmt|p\x00|"), 1)
	commitValue := binary.BigEndian.AppendUint64([]byte{1}, 2)
	intentValue := make([]byte, 18)
	intentValue[0] = 1
	binary.BigEndian.PutUint64(intentValue[1:], 1)
	const primary = "primary"
	lockValue := make([]byte, 26+len(primary))
	lockValue[0] = 1
	binary.BigEndian.PutUint64(lockValue[1:], 1)
	binary.BigEndian.PutUint64(lockValue[18:], uint64(len(primary)))
	copy(lockValue[26:], primary)
	rollbackKey := binary.BigEndian.AppendUint64([]byte("!txn|rb|"+primary), 1)
	ctx := t.Context()
	require.NoError(t, st.ApplyMutationsRaftAt(ctx, []*store.KVPairMutation{
		{Op: store.OpTypePut, Key: []byte("!redis|txn-wide-hash|h")},
		{Op: store.OpTypePut, Key: []byte("!redis|txn-wide-list|gone")},
	}, nil, 1, 1, 1))
	require.NoError(t, st.ApplyMutationsRaftAt(ctx, []*store.KVPairMutation{
		{Op: store.OpTypePut, Key: []byte("!redis|txn-wide-hash|h")},
		{Op: store.OpTypePut, Key: []byte("!redis|txn-wide-set|s")},
		{Op: store.OpTypePut, Key: []byte("!redis|txn-wide-list|l")},
		{Op: store.OpTypePut, Key: []byte("!redis|txn-wide-zset|z")},
		{Op: store.OpTypePut, Key: []byte("!redis|str|ordinary"), Value: []byte("value")},
		{Op: store.OpTypePut, Key: []byte("!txn|lock|secondary"), Value: lockValue},
		{Op: store.OpTypePut, Key: []byte("!txn|int|orphan"), Value: intentValue},
		{Op: store.OpTypePut, Key: commitKey, Value: commitValue},
		{Op: store.OpTypePut, Key: rollbackKey, Value: []byte{1}},
		{Op: store.OpTypePut, Key: []byte("!txn|rb|bad"), Value: []byte{1}},
	}, nil, 2, 2, 2))
	require.NoError(t, st.ApplyMutationsRaftAt(ctx, []*store.KVPairMutation{
		{Op: store.OpTypeDelete, Key: []byte("!redis|txn-wide-list|gone")},
	}, nil, 3, 3, 3))
	snap, err := st.Snapshot()
	require.NoError(t, err)
	var output bytes.Buffer
	_, err = snap.WriteTo(&output)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	return output.Bytes()
}
