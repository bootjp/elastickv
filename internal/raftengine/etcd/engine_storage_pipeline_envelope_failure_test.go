package etcd

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const invalidEnvelopeKey = "invalid-envelope-must-not-apply"

var invalidEnvelopeCases = []struct {
	mode         string
	admissionErr error
}{
	{"plaintext", encryption.ErrEnvelopeVersion},
	{"tampered-tag", encryption.ErrIntegrity},
	{"missing-cipher", raftengine.ErrNativeAdmissionDenied},
}

func invalidEnvelopeWrapper(c *envelopeNativeCluster, mode string) kv.RaftPayloadWrapper {
	return func(payload []byte) ([]byte, error) {
		if mode == "plaintext" {
			return payload, nil
		}
		wrapped, err := c.wrap(payload)
		if err == nil && mode == "tampered-tag" {
			wrapped[len(wrapped)-1] ^= 0xff
		}
		return wrapped, err
	}
}

func TestEnginePipelineNativeRaftEnvelopeRejectedBeforeAppend(t *testing.T) {
	for _, tc := range invalidEnvelopeCases {
		t.Run(tc.mode, func(t *testing.T) {
			c := newEnvelopeNativeCluster(t, tc.mode == "missing-cipher")
			e := c.nodes[0].engine
			c.wait(t, func() bool {
				s := e.Status()
				return s.AppliedIndex >= 2 && s.AppliedIndex == s.LastLogIndex && s.AppliedIndex == s.CommitIndex
			}, "initial committed native leader no-op")
			before := e.Status()
			c.group.SetRaftPayloadWrap(invalidEnvelopeWrapper(c, tc.mode))
			done := c.write([]byte(invalidEnvelopeKey), []byte("refuse-this-write"), 300)
			result := testutil.Recv(t, done, 5*time.Second, "invalid proposal admission")
			require.ErrorIs(t, result.err, tc.admissionErr)
			require.Nil(t, result.response)
			select {
			case <-e.Done():
				t.Fatalf("admission halted the engine: %v", e.Err())
			default:
			}
			after := e.Status()
			require.Equal(t, before.LastLogIndex, after.LastLogIndex)
			require.Equal(t, before.CommitIndex, after.CommitIndex)
			require.Equal(t, before.AppliedIndex, e.AppliedIndex())
			_, err := c.stores[0].GetAt(t.Context(), []byte(invalidEnvelopeKey), 300)
			require.ErrorIs(t, err, store.ErrKeyNotFound)
		})
	}
}

func TestEnginePipelineNativeRaftEnvelopeInvalidApplyFailsClosed(t *testing.T) {
	for _, tc := range invalidEnvelopeCases {
		t.Run(tc.mode, func(t *testing.T) { testEnvelopeNativeInvalidApply(t, tc.mode) })
	}
}

func testEnvelopeNativeInvalidApply(t *testing.T, mode string) {
	t.Helper()
	c := newEnvelopeNativeCluster(t, mode == "missing-cipher")
	e := c.nodes[2].engine
	c.wait(t, func() bool { return e.AppliedIndex() >= 2 }, "initial leader no-op on follower")
	c.partition3.Store(true)
	before := e.AppliedIndex()
	prevTerm, err := e.storage.Term(before)
	require.NoError(t, err)
	durable, present, err := c.fsms[2].LastAppliedIndex()
	require.NoError(t, err)

	raw, err := proto.Marshal(&pb.Request{Ts: 300, Mutations: []*pb.Mutation{
		{Op: pb.Op_PUT, Key: []byte(invalidEnvelopeKey), Value: []byte("refuse-this-write")},
	}})
	require.NoError(t, err)
	payload, err := invalidEnvelopeWrapper(c, mode)(append([]byte{0}, raw...))
	require.NoError(t, err)
	index := before + 1
	entry := &raftpb.Entry{Type: raftpb.EntryNormal.Enum(), Term: proto.Uint64(prevTerm),
		Index: proto.Uint64(index), Data: encodeProposalEnvelope(1000, payload)}
	c.fatal = true
	require.NoError(t, e.handleTransportMessage(t.Context(), raftpb.Message{
		Type: raftpb.MsgApp.Enum(), From: proto.Uint64(1), To: proto.Uint64(3), Term: entry.Term,
		Index: proto.Uint64(before), LogTerm: proto.Uint64(prevTerm), Commit: proto.Uint64(index),
		Entries: []*raftpb.Entry{entry},
	}))
	testutil.Closed(t, e.Done(), 5*time.Second, "committed invalid envelope did not halt follower")
	require.True(t, errors.Is(e.Err(), ErrRaftUnwrapFailed), "unexpected apply failure: %v", e.Err())
	require.Equal(t, before, e.AppliedIndex())
	after, stillPresent, err := c.fsms[2].LastAppliedIndex()
	require.NoError(t, err)
	require.Equal(t, present, stillPresent)
	require.Equal(t, durable, after)
	_, err = c.stores[2].GetAt(t.Context(), []byte(invalidEnvelopeKey), 300)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	selected, err := readWALRestoreState(zap.NewNop(), filepath.Join(e.dataDir, walDirName), filepath.Join(e.dataDir, snapDirName))
	require.NoError(t, err)
	defer func() { require.NoError(t, selected.w.Close()) }()
	require.Equal(t, index, selected.hardState.GetCommit())
	require.NotEmpty(t, selected.entries)
	require.True(t, proto.Equal(entry, &selected.entries[len(selected.entries)-1]), "committed WAL tail must retain the refused entry")
}
