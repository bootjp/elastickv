package etcd

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// These are descriptor/classification checks, not evidence of an admitted Step.
func TestCoveredSnapshotDescriptor(t *testing.T) {
	badVersion := encodeSnapshotToken(3, 1)
	badVersion[snapshotTokenMagicLen]++
	for _, tc := range []struct {
		name                         string
		index, term, message, commit uint64
		data                         []byte
		want                         bool
	}{
		{"below-commit", 3, 2, 4, 4, []byte("inline"), true},
		{"equal-commit", 4, 2, 4, 4, []byte("inline"), true},
		{"above-commit", 5, 2, 4, 4, []byte("inline"), false},
		{"zero-index", 0, 2, 4, 4, []byte("inline"), false},
		{"zero-checkpoint-term", 3, 0, 4, 4, []byte("inline"), false},
		{"future-checkpoint-term", 3, 5, 4, 4, []byte("inline"), false},
		{"empty-payload", 3, 2, 4, 4, nil, false},
		{"bound-token", 3, 2, 4, 4, encodeSnapshotToken(3, 1), true},
		{"wrong-token-index", 3, 2, 4, 4, encodeSnapshotToken(4, 1), false},
		{"invalid-token-version", 3, 2, 4, 4, badVersion, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &raftpb.Message{Type: raftpb.MsgSnap.Enum(), Term: proto.Uint64(tc.message),
				Snapshot: &raftpb.Snapshot{Data: tc.data, Metadata: &raftpb.SnapshotMetadata{
					Index: proto.Uint64(tc.index), Term: proto.Uint64(tc.term),
				}}}
			require.Equal(t, tc.want, coveredSnapshotDescriptor(m, tc.commit))
		})
	}
	require.False(t, coveredSnapshotDescriptor(&raftpb.Message{}, 4))
	require.False(t, coveredSnapshotDescriptor(&raftpb.Message{Snapshot: &raftpb.Snapshot{}}, 4))
}

func TestCoveredSnapshotGenerationFences(t *testing.T) {
	for name, mutate := range map[string]func(*Engine, *raftpb.Message){
		"message-kind":             func(_ *Engine, m *raftpb.Message) { m.Type = raftpb.MsgApp.Enum() },
		"unprotected":              func(e *Engine, _ *raftpb.Message) { e.nativeAdmission = nil },
		"async":                    func(e *Engine, _ *raftpb.Message) { e.storagePipeline = &engineStoragePipeline{} },
		"configuration-transition": func(e *Engine, _ *raftpb.Message) { e.configurationTransition.Store(true) },
		"snapshot-transition":      func(e *Engine, _ *raftpb.Message) { e.snapshotTransition.Store(true) },
		"restore":                  func(e *Engine, _ *raftpb.Message) { e.snapshotRestoring.Store(true) },
		"unknown-configuration":    func(e *Engine, _ *raftpb.Message) { e.nativeConfigurationIndex = 0 },
		"configuration-mismatch":   func(e *Engine, _ *raftpb.Message) { e.nativeConfigurationIndex = 2 },
		"configuration-replay":     func(e *Engine, _ *raftpb.Message) { e.snapshotConfigurationReplayIndex = 1 },
		"pending-configuration":    func(e *Engine, _ *raftpb.Message) { e.pendingConfChangeIndex.Store(2) },
		"unknown-learner": func(_ *Engine, m *raftpb.Message) {
			m.Snapshot.Metadata.ConfState.Learners = []uint64{4}
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := identityElectionEngine(t, 1)
			e.nativeConfigurationIndex = 1
			require.NoError(t, e.rawNode.Step(&raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(),
				From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(1)}))
			require.NoError(t, e.drainReady())
			e.nativeAdmission = &recordingAdmission{}
			snapshot, err := e.storage.Snapshot()
			require.NoError(t, err)
			snapshot.Data = []byte("classification only")
			m := &raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(2),
				To: proto.Uint64(1), Term: proto.Uint64(1), Snapshot: snapshot}
			require.True(t, e.coveredSyncSnapshot(m))
			mutate(e, m)
			require.False(t, e.coveredSyncSnapshot(m))
		})
	}
}
