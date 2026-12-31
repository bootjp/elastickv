package etcd

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMVCCWALV2ScrubFailureRevokesLeaseDuringSave(t *testing.T) {
	j, s := openObservedJournal(t)
	e := &Engine{closeCh: make(chan struct{}), status: raftengine.Status{State: raftengine.StateLeader}}
	e.isLeader.Store(true)
	e.singleNodeLeaderAckMonoNs.Store(123)
	require.NoError(t, e.CheckServing(t.Context()))
	require.False(t, e.LastQuorumAck().IsZero())
	b := j.current.Boundary
	f, err := os.OpenFile(filepath.Join(j.dir, walDirName, b.LastSegment), os.O_RDWR, 0)
	require.NoError(t, err)
	var data [1]byte
	_, err = f.ReadAt(data[:], 8)
	require.NoError(t, err)
	data[0] ^= 1
	_, err = f.WriteAt(data[:], 8)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	s.startInspection(walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 1 << 26, maxBytes: 1 << 20}, e.quarantineWALV2, e.walV2Checking.Store)
	t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
	s.mu.Lock()
	defer s.mu.Unlock()
	require.True(t, s.beginScanLocked(t.Context(), s.scrub))
	job := s.scrub.active
	select {
	case <-job.finished:
	case <-time.After(5 * time.Second):
		t.Fatal("scan depended on the save lock")
	}
	require.ErrorContains(t, job.err, "digest differs")
	require.Error(t, e.CheckServing(t.Context()))
	require.True(t, e.LastQuorumAck().IsZero())
	require.ErrorIs(t, e.walV2QuarantineError(), job.err)
}

func TestMVCCWALV2QuarantineDuringMembershipChange(t *testing.T) {
	req := adminRequest{id: 1, done: make(chan adminResult, 1)}
	e := &Engine{closeCh: make(chan struct{}), doneCh: make(chan struct{}),
		status:         raftengine.Status{State: raftengine.StateLeader, Leader: raftengine.LeaderInfo{ID: "A"}},
		pendingConfigs: map[uint64]adminRequest{1: req}}
	fault := errors.New("WAL inspection failed")
	e.quarantineWALV2(fault)
	e.failPending(e.currentErrorOrClosed())
	t.Run("pending config", func(t *testing.T) {
		res, err := e.finishAdminRequest(t.Context(), req, <-req.done)
		require.Zero(t, res.index)
		require.ErrorIs(t, err, fault)
		require.ErrorIs(t, err, raftengine.ErrLeadershipLost)
	})
	t.Run("transfer", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := e.waitForLeadershipTransfer(ctx, Peer{ID: "B", NodeID: 2})
		require.ErrorIs(t, err, fault)
		require.ErrorIs(t, err, raftengine.ErrLeadershipLost)
	})
}

func TestMVCCWALV2QueuedReadIsFenced(t *testing.T) {
	e := &Engine{closeCh: make(chan struct{}), doneCh: make(chan struct{}), readCh: make(chan readRequest)}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan readResult, 1)
	go func() {
		index, err := e.LinearizableRead(ctx)
		result <- readResult{index: index, err: err}
	}()
	fault := errors.New("late read fault")
	select {
	case req := <-e.readCh:
		e.quarantineWALV2(fault)
		req.done <- readResult{index: 53}
	case <-ctx.Done():
		t.Fatal("read did not reach owner")
	}
	res := <-result
	require.ErrorIs(t, res.err, fault)
	require.Zero(t, res.index)
}

func TestMVCCWALV2QuarantineStopsIdleEngine(t *testing.T) {
	for _, async := range []bool{false, true} {
		name := "sync"
		if async {
			name = "async"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			_, receipt := seedMVCCStartupReceipt(t, dir)
			st, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			cfg := testMVCCStartupConfig(dir, nil, NewGRPCTransport(nil))
			attachTestMVCCCertificate(t, &cfg, receipt)
			j := &mvccWALJournal{dir: dir, certificate: *cfg.mvccStartupCertificate}
			require.NoError(t, j.initialize(t.Context()))
			cfg.mvccStartupCertificate, cfg.mvccWALJournal, cfg.asyncMVCCStorage = nil, j, async
			cfg.StateMachine = kv.NewKvFSMWithHLC(st, kv.NewHLC(), testMVCCActivationAuthorizer(),
				kv.WithAuthenticatedMVCCStartup(func(_ context.Context, a store.MVCCActivation, commit uint64) ([32]byte, error) {
					return j.current.verifyStartupCut(a.Group, a.Index, a.Term, commit, a.Lineage, a.EntryDigest)
				}))
			e, err := Open(t.Context(), cfg)
			require.NoError(t, err)
			fault := errors.New("test disk mismatch")
			t.Cleanup(func() { require.ErrorIs(t, e.Close(), fault) })
			require.Equal(t, raftengine.StateLeader, e.State())
			e.walV2Checking.Store(true)
			_, err = e.Propose(t.Context(), nil)
			require.Equal(t, codes.Unavailable, status.Code(err))
			_, err = e.LinearizableRead(t.Context())
			require.Equal(t, codes.Unavailable, status.Code(err))
			require.True(t, e.ReadinessState().Restoring)
			e.walV2Checking.Store(false)

			native, ok := nativeStorageFor(e.persist)
			require.True(t, ok)
			native.mu.Lock()
			j.pending = true
			e.quarantineWALV2(fault)
			native.mu.Unlock()
			e.quarantineWALV2(errors.New("later fault"))
			require.Equal(t, raftengine.StateShutdown, e.State())
			require.True(t, e.LastQuorumAck().IsZero())
			require.ErrorIs(t, e.Err(), fault)
			_, err = e.Propose(t.Context(), nil)
			require.ErrorIs(t, err, fault)
			select {
			case <-e.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("idle engine did not stop after WAL quarantine")
			}
		})
	}
}

func TestMVCCWALV2QuarantineFencesQueuedResults(t *testing.T) {
	e := &Engine{closeCh: make(chan struct{}), doneCh: make(chan struct{})}
	fault := errors.New("late WAL mismatch")
	req := prepareDispatchRequest(raftpb.Message{Type: raftpb.MsgAppResp.Enum(), To: new(uint64(2))})
	dispatched := 0
	e.dispatchFn = func(context.Context, dispatchRequest) error {
		dispatched++
		return nil
	}
	e.quarantineWALV2(fault)
	e.handleDispatchRequest(t.Context(), req)
	require.Zero(t, dispatched)
	require.ErrorIs(t, e.dispatchTransport(t.Context(), req), fault)
	require.ErrorIs(t, e.handoffDispatch(t.Context(), req, ""), fault)
	require.Zero(t, dispatched)
	res, err := e.finishAdminRequest(t.Context(), adminRequest{}, adminResult{index: 53})
	require.ErrorIs(t, err, fault)
	require.ErrorIs(t, err, raftengine.ErrLeadershipLost)
	require.Zero(t, res.index)
}

func TestMVCCWALV2DispatchedProposalResult(t *testing.T) {
	for _, quarantine := range []bool{false, true} {
		name := "checking"
		if quarantine {
			name = "quarantined"
		}
		t.Run(name, func(t *testing.T) {
			e := &Engine{proposeCh: make(chan proposalRequest), closeCh: make(chan struct{}), doneCh: make(chan struct{})}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			results := make(chan proposalResult, 1)
			go func() {
				result, err := e.Propose(ctx, []byte("mutation"))
				results <- proposalResult{result: result, err: err}
			}()
			select {
			case request := <-e.proposeCh:
				committed := proposalResult{result: &raftengine.ProposalResult{CommitIndex: 5}}
				if quarantine {
					e.quarantineWALV2(errors.New("test disk mismatch"))
				} else {
					e.walV2Checking.Store(true)
				}
				request.done <- committed
			case <-ctx.Done():
				t.Fatal("proposal never reached the owner")
			}
			result := <-results
			if quarantine {
				require.ErrorIs(t, result.err, raftengine.ErrLeadershipLost)
				require.Nil(t, result.result)
			} else {
				require.NoError(t, result.err)
				require.Equal(t, uint64(5), result.result.CommitIndex)
			}
		})
	}
}

func TestMVCCWALV2QuarantineFreezesPendingDiskCompletion(t *testing.T) {
	e := newOwnedPipelineApplyWitness(t, newPipelineFailureFSM(nil))
	e.closeCh = make(chan struct{})
	p := e.storagePipeline
	require.NoError(t, e.rawNode.Step(&raftpb.Message{
		Type: messageTypePtr(raftpb.MsgApp), From: uint64Ptr(1), To: uint64Ptr(2),
		Term: uint64Ptr(2), Index: uint64Ptr(1), LogTerm: uint64Ptr(1), Commit: uint64Ptr(2),
		Entries: []*raftpb.Entry{{Index: uint64Ptr(2), Term: uint64Ptr(2)}},
	}))
	require.NoError(t, e.foldPipelineReady())
	require.NoError(t, p.flush())
	completion := awaitOwnedPipelineCompletion(t, p.disk)
	require.NoError(t, completion.err)
	before := p.diskRetired
	fault := errors.New("test disk mismatch")
	e.quarantineWALV2(fault)
	require.ErrorIs(t, e.completePipelineDisk(completion), fault)
	require.Equal(t, before, p.diskRetired)
	require.Empty(t, p.applyDeferred)
	require.ErrorIs(t, e.routePipelineResponses([]*raftpb.Message{{Type: messageTypePtr(raftpb.MsgAppResp)}}), fault)
}
