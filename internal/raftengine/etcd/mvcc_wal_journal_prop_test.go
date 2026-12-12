package etcd

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"pgregory.net/rapid"
)

func TestMVCCWALOrdinaryRecordCodecProperty(t *testing.T) {
	j, storage := openMVCCWALTestJournal(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, storage.Close()) })
	previous := j.current

	rapid.Check(t, func(rt *rapid.T) {
		data := rapid.SliceOfN(rapid.Byte(), 0, 256).Draw(rt, "entry data")
		index := previous.Boundary.Last + 1
		term := previous.Boundary.Term + 1
		state := &raftpb.HardState{Term: proto.Uint64(term), Vote: proto.Uint64(1), Commit: proto.Uint64(index)}
		entry := &raftpb.Entry{Index: proto.Uint64(index), Term: proto.Uint64(term), Data: data}
		prepared, err := j.prepare(context.Background(), state, []*raftpb.Entry{entry})
		require.NoError(rt, err)

		dir := t.TempDir()
		require.NoError(rt, writeMVCCWALJournalRecord(dir, mvccWALPrepareFile, prepared))
		var decoded mvccWALPreparation
		require.NoError(rt, readMVCCWALJournalRecord(dir, mvccWALPrepareFile, &decoded))
		require.Equal(rt, prepared, decoded)
		require.NoError(rt, j.authenticatePrepared(decoded))
		gotState, gotEntries, err := decoded.decodeUpdate()
		require.NoError(rt, err)
		require.True(rt, proto.Equal(state, gotState))
		require.Len(rt, gotEntries, 1)
		require.True(rt, proto.Equal(entry, gotEntries[0]))

		changed := decoded
		changed.After.Commit++
		require.ErrorContains(rt, j.authenticatePrepared(changed), "authentication failed")
		changed = decoded
		changed.Binding.Replica++
		require.ErrorContains(rt, j.authenticatePrepared(changed), "authentication failed")

		committed := previous
		committed.Sequence = decoded.Sequence
		committed.PreparedTag = decoded.Tag
		committed.Boundary = decoded.After
		committed.Boundary.Physical = previous.Boundary.Physical
		committed.Tag, err = committed.tag(testMVCCReceiptKey)
		require.NoError(rt, err)
		require.NoError(rt, writeMVCCWALJournalRecord(dir, mvccWALCommitFile, committed))
		var readCommit mvccWALRecoveryReceipt
		require.NoError(rt, readMVCCWALJournalRecord(dir, mvccWALCommitFile, &readCommit))
		require.Equal(rt, committed, readCommit)
		require.NoError(rt, readCommit.verify(previous.KeyID, testMVCCReceiptKey, previous.Binding, previous.Activation, committed.Boundary))
		readCommit.Boundary.Commit++
		require.ErrorContains(rt, readCommit.verify(previous.KeyID, testMVCCReceiptKey, previous.Binding, previous.Activation, committed.Boundary), "authentication failed")

		path := filepath.Join(dir, mvccWALCommitFile)
		raw, err := os.ReadFile(path)
		require.NoError(rt, err)
		require.NoError(rt, os.WriteFile(path, bytes.Join([][]byte{raw, []byte(" ")}, nil), 0o600))
		require.ErrorContains(rt, readMVCCWALJournalRecord(dir, mvccWALCommitFile, &mvccWALRecoveryReceipt{}), "noncanonical")
	})
}
