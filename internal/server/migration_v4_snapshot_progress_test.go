package server

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

// A snapshot can cover the Redis writes while a progress proposal is in flight.
// Reaching the index must not mask a second, rejected identity activation.
type v4SnapshotRecorder struct {
	raftengine.Engine
	status        raftengine.Status
	proposals     [][]byte
	proposalErr   error
	rejectFence   bool
	delaySnapshot bool
	admissions    []<-chan struct{}
}

func (e *v4SnapshotRecorder) Status() raftengine.Status { return e.status }

func (e *v4SnapshotRecorder) Propose(ctx context.Context, payload []byte) (*raftengine.ProposalResult, error) {
	e.proposals = append(e.proposals, bytes.Clone(payload))
	e.admissions = append(e.admissions, ctx.Done())
	if e.proposalErr != nil {
		return nil, e.proposalErr
	}
	if !e.delaySnapshot || len(e.proposals) > 1 {
		e.status.LastSnapshotIndex = e.status.AppliedIndex
	}
	e.status.AppliedIndex++
	result := &raftengine.ProposalResult{CommitIndex: e.status.AppliedIndex}
	if e.rejectFence || !bytes.Equal(payload, kv.EncodeCommitTSFenceActivation()) {
		result.Response = kv.ErrVersionCASUnavailable
	}
	return result, nil
}

func newV4SnapshotTarget(t *testing.T) (*clusterbootstrap.GroupRuntime, *v4SnapshotRecorder) {
	t.Helper()
	gate := bootstrapIngressFixture(t)
	bootstrapIngressLoadCatalog(t, gate)
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	fsm := kv.NewKvFSMWithHLC(st, kv.NewHLC())
	require.Nil(t, fsm.Apply(kv.EncodePrefixCommitTSFenceActivation()))
	meta := testutil.RequireType[store.RaftControlMetadataStore](t, st)
	require.NoError(t, meta.ApplyRaftControlMetadata(t.Context(), func(ctx context.Context) error {
		return meta.StageRaftControlMetadata(ctx, []byte(store.MigrationVersionIdentityMarkerKey), []byte{1})
	}))
	engine := &v4SnapshotRecorder{status: raftengine.Status{Term: 1, ConfigurationIndex: 1, AppliedIndex: 10, LastSnapshotIndex: 9}}
	rt := &clusterbootstrap.GroupRuntime{
		GroupRuntime:    &noderuntime.GroupRuntime{Spec: noderuntime.GroupSpec{ID: 1}, Engine: engine, Store: st},
		BootstrapDomain: gate.Domain,
	}
	return rt, engine
}

func TestV4RedisSnapshotProgress(t *testing.T) {
	t.Run("behind", func(t *testing.T) {
		rt, engine := newV4SnapshotTarget(t)
		required := engine.Status().AppliedIndex
		snapshotV4RedisWrites(t, t.Context(), rt)
		require.Equal(t, [][]byte{kv.EncodeCommitTSFenceActivation()}, engine.proposals)
		require.Equal(t, required, engine.Status().LastSnapshotIndex)
	})
	t.Run("already covered", func(t *testing.T) {
		rt, engine := newV4SnapshotTarget(t)
		engine.status.LastSnapshotIndex = engine.status.AppliedIndex
		snapshotV4RedisWrites(t, t.Context(), rt)
		require.Empty(t, engine.proposals)
	})
	t.Run("each entry has its own admission", func(t *testing.T) {
		rt, engine := newV4SnapshotTarget(t)
		engine.delaySnapshot = true
		snapshotV4RedisWrites(t, t.Context(), rt)
		require.Len(t, engine.admissions, 2)
		require.NotEqual(t, engine.admissions[0], engine.admissions[1])
		for _, done := range engine.admissions {
			select {
			case <-done:
			default:
				t.Fatal("snapshot admission still active")
			}
		}
	})
	t.Run("apply rejection survives snapshot completion", func(t *testing.T) {
		rt, engine := newV4SnapshotTarget(t)
		required := engine.Status().AppliedIndex
		engine.rejectFence = true
		err := waitV4RedisSnapshot(t.Context(), rt)
		require.ErrorContains(t, err, "rejected on apply")
		require.ErrorContains(t, err, "required_index=10 applied_index=11 snapshot_index=10")
		require.Equal(t, required, engine.Status().LastSnapshotIndex)
		require.Len(t, engine.proposals, 1)
	})
	t.Run("canceled proposal with live contexts", func(t *testing.T) {
		rt, engine := newV4SnapshotTarget(t)
		engine.proposalErr = context.Canceled
		err := waitV4RedisSnapshot(t.Context(), rt)
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorContains(t, err, "propose snapshot progress")
		require.ErrorContains(t, err, "required_index=10 applied_index=10 snapshot_index=9")
		require.ErrorContains(t, err, "term=1 progress_attempts=1 elapsed=")
		require.ErrorContains(t, err, "parent_err=<nil> wait_err=<nil>")
		require.Len(t, engine.proposals, 1)
	})
	t.Run("proposal failure releases admission", func(t *testing.T) {
		rt, engine := newV4SnapshotTarget(t)
		engine.proposalErr = raftengine.ErrStaleAdmissionTerm
		require.ErrorIs(t, advanceV4RedisSnapshot(t.Context(), rt), engine.proposalErr)
		require.Len(t, engine.admissions, 1)
		select {
		case <-engine.admissions[0]:
		default:
			t.Fatal("failed proposal kept admission active")
		}
	})
	t.Run("expired parent", func(t *testing.T) {
		rt, engine := newV4SnapshotTarget(t)
		ctx, cancel := context.WithDeadline(t.Context(), time.Time{})
		defer cancel()
		err := waitV4RedisSnapshot(ctx, rt)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "progress_attempts=0")
		require.ErrorContains(t, err, "parent_err=context deadline exceeded wait_err=context deadline exceeded")
		require.Empty(t, engine.proposals)
	})
	t.Run("missing identity despite completed snapshot", func(t *testing.T) {
		rt, engine := newV4SnapshotTarget(t)
		engine.status.LastSnapshotIndex = engine.status.AppliedIndex
		meta := testutil.RequireType[store.RaftControlMetadataStore](t, rt.Store)
		require.NoError(t, meta.ApplyRaftControlMetadata(t.Context(), func(ctx context.Context) error {
			return meta.DeleteRaftControlMetadata(ctx, []byte(store.MigrationVersionIdentityMarkerKey))
		}))
		require.ErrorContains(t, waitV4RedisSnapshot(t.Context(), rt), "migration version identity inactive")
		require.Empty(t, engine.proposals)
	})
	t.Run("missing fence", func(t *testing.T) {
		rt, engine := newV4SnapshotTarget(t)
		rt.Store = store.NewMVCCStore()
		t.Cleanup(func() { require.NoError(t, rt.Store.Close()) })
		require.ErrorContains(t, waitV4RedisSnapshot(t.Context(), rt), "commit timestamp fence inactive")
		require.Empty(t, engine.proposals)
	})
}
