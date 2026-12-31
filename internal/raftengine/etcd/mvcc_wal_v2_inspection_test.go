package etcd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// Let the running worker discover a faulty replica without any new proposals
// or administrative health check. The other two voters must still commit.
func TestMVCCWALV2InspectionIsolatesOneVoter(t *testing.T) {
	if !mvccWALV2Supported() {
		t.Skip("requires the native WAL writer -overlay")
	}
	t.Run("sync-follower", func(t *testing.T) { checkWALV2FaultyVoter(t, false, 2) })
	t.Run("async-leader", func(t *testing.T) { checkWALV2FaultyVoter(t, true, 0) })
}

func checkWALV2FaultyVoter(t *testing.T, async bool, victim int) {
	t.Helper()
	cluster, replicas := openInspectedCluster(t)
	cluster.reopenWALV2TestStores()
	cluster.openWALV2TestEngines(replicas, async)
	leader := cluster.requireLeader(0)
	const marker = "isolated WAL corruption marker"
	cluster.waitForAllApplied(proposeWALV2TestValue(t, leader.engine, 2, marker))
	target := cluster.nodes[victim]
	engine := target.engine
	native, ok := nativeStorageFor(engine.persist)
	require.True(t, ok)
	func() {
		native.mu.Lock()
		defer native.mu.Unlock()
		require.NotNil(t, native.scrub)
		damageV2Entry(t, native.mvccJournal, marker)
	}()
	select {
	case <-engine.Done():
	case <-time.After(25 * time.Second):
		t.Fatal("background verification did not stop damaged voter")
	}
	target.adminEngine.Store(nil)
	target.engine = nil
	require.ErrorContains(t, engine.Close(), "WAL v2 quarantine")
	require.Error(t, engine.CheckServing(t.Context()))
	require.Equal(t, raftengine.StateShutdown, engine.State())
	require.True(t, replicas[victim].journal.pending)
	_, err := engine.Propose(t.Context(), []byte("forbidden"))
	require.Error(t, err)
	_, err = engine.LinearizableRead(t.Context())
	require.Error(t, err)
	live := append([]*transportTestNode(nil), cluster.nodes[:victim]...)
	live = append(live, cluster.nodes[victim+1:]...)
	survivor := waitForLeaderNode(t, live)
	committed := proposeWALV2TestValue(t, survivor.engine, 3, "surviving majority")
	for _, node := range live {
		require.Eventually(t, func() bool { return node.engine.AppliedIndex() >= committed }, 5*time.Second, 20*time.Millisecond)
	}
	for i, st := range cluster.stores {
		if i == victim {
			continue
		}
		value, err := st.GetAt(t.Context(), []byte("wal-v2"), 3)
		require.NoError(t, err)
		require.Equal(t, "surviving majority", string(value))
	}
}

type lateCloseErrorStorage struct{ etcdstorage.Storage }

func (s lateCloseErrorStorage) Close() error {
	return errors.Join(s.Storage.Close(), errors.New("late close error"))
}

func TestMVCCWALV2InspectionReopenAfterSyncFailure(t *testing.T) {
	t.Run("normal", func(t *testing.T) { checkInspectionReopen(t, false) })
	t.Run("late close error", func(t *testing.T) { checkInspectionReopen(t, true) })
}

func checkInspectionReopen(t *testing.T, lateError bool) {
	t.Helper()
	j, s := openObservedJournal(t)
	s.startInspection(walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 32 << 20, maxBytes: 1 << 20}, func(error) {}, func(bool) {})
	t.Cleanup(s.stopInspection)
	b := j.current.Boundary
	i := b.Last + 1
	writer, ok := any(s.w).(mvccWALV2Writer)
	require.True(t, ok)
	func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		err := s.saveInspectedV2(&raftpb.HardState{Term: new(b.Term + 1), Commit: &i}, []*raftpb.Entry{testMVCCWALEntry(i, b.Term+1, "redo")}, interruptedV2Writer{writer})
		require.ErrorContains(t, err, "injected failure after sync")
	}()
	s.stopInspection()
	require.Error(t, j.inspection.failure())
	if lateError {
		s.Storage = lateCloseErrorStorage{s.Storage}
		require.ErrorContains(t, s.Close(), "late close error")
	} else {
		require.NoError(t, s.Close())
	}
	require.NoError(t, j.startOwnedWAL(OpenConfig{}))
	require.Equal(t, i, j.current.Boundary.Commit)
	require.False(t, j.pending)
	require.NoFileExists(t, filepath.Join(j.dir, mvccWALPrepareFile))
	require.Error(t, s.scrub.failure())
}

func TestMVCCWALV2InspectionRejectsIdleTail(t *testing.T) {
	j, s := openObservedJournal(t)
	b := j.current.Boundary
	f, err := os.OpenFile(filepath.Join(j.dir, walDirName, b.LastSegment), os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte{1}, b.LastRecordEnd+1024)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	failed := make(chan error, 1)
	s.startInspection(walV2InspectionPolicy{interval: 25 * time.Millisecond, maxAge: time.Hour, rate: 32 << 20, maxBytes: 1 << 20}, func(err error) { failed <- err }, func(bool) {})
	t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
	select {
	case err := <-failed:
		require.ErrorContains(t, err, "nonzero data after WAL end")
	case <-time.After(4 * time.Second):
		t.Fatal("worker did not propagate padding damage")
	}
}

func TestMVCCWALV2InspectionByteLimitDetectsDamage(t *testing.T) {
	j, s := openObservedJournal(t)
	failed := make(chan error, 1)
	var reads atomic.Int64
	j.observeReadback = func(float64) { reads.Add(1) }
	s.startInspection(walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 1, maxBytes: 1024}, func(err error) { failed <- err }, func(bool) {})
	t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
	b := j.current.Boundary
	const marker = "older inspected payload"
	require.NoError(t, s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+1, b.Term, marker)}))
	require.Zero(t, reads.Load())
	damageV2Entry(t, j, marker)
	err := s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+2, b.Term, strings.Repeat("x", 2048))})
	require.Error(t, err)
	require.EqualValues(t, 1, reads.Load())
	require.Len(t, failed, 1)
	require.Error(t, s.Save(nil, nil))
}

func TestMVCCWALV2InspectionByteLimitChecksPadding(t *testing.T) {
	j, s := openObservedJournal(t)
	failed := make(chan error, 1)
	s.startInspection(walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 1, maxBytes: 1024}, func(err error) { failed <- err }, func(bool) {})
	t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
	b := j.current.Boundary
	f, err := os.OpenFile(filepath.Join(j.dir, walDirName, b.LastSegment), os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte{1}, b.LastRecordEnd+(128<<10))
	require.NoError(t, err)
	require.NoError(t, f.Close())
	err = s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+1, b.Term, strings.Repeat("x", 2048))})
	require.ErrorContains(t, err, "nonzero data after WAL end")
	require.True(t, j.pending)
	require.Len(t, failed, 1)
}

func TestMVCCWALV2InspectionDoesNotDependOnSnapshotListing(t *testing.T) {
	j, s := openObservedJournal(t)
	failed := make(chan error, 1)
	s.startInspection(walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 1, maxBytes: 1024}, func(err error) { failed <- err }, func(bool) {})
	t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
	s.mu.Lock()
	defer s.mu.Unlock()
	// Make snapshot enumeration unavailable during a periodic WAL check.
	// Checkpoints and recovery still require these files.
	dir := filepath.Join(j.dir, snapDirName)
	require.NoError(t, os.Rename(dir, dir+".away"))
	defer func() { require.NoError(t, os.Rename(dir+".away", dir)) }()
	s.scrub.lastVerified = time.Now().Add(-s.scrub.policy.maxAge)
	require.NoError(t, s.checkBudgetLocked(t.Context(), nil))
	require.NotNil(t, s.scrub.firstScan)
	require.Equal(t, j.current, s.scrub.firstScan.mvccWALRecoveryReceipt)
	require.Empty(t, failed)
}

func TestMVCCWALV2InspectionDeadlineStartsAtPin(t *testing.T) {
	var deadline atomic.Pointer[time.Time]
	w := &walV2Scrubber{policy: walV2InspectionPolicy{maxAge: time.Minute, deadline: &deadline}}
	start := time.Now().Add(-20 * time.Second)
	w.recordVerified(start.Add(-10 * time.Second))
	w.creditScanLocked(&walV2Scan{started: start, pin: &mvccWALV2Pin{paddingVerified: true}})
	require.Equal(t, start, w.lastVerified)
	require.NotNil(t, deadline.Load())
	require.Equal(t, start.Add(time.Minute), *deadline.Load())
}

func TestMVCCWALV2InspectionReportsExclusiveModeOnce(t *testing.T) {
	var out bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&out, nil)))
	defer slog.SetDefault(previous)
	w := &walV2Scrubber{}
	w.completeInspectionLocked(mvccWALRecoveryReceipt{Sequence: 42}, "exclusive")
	eventToReport := w.takeFirstScanLocked()
	require.NotNil(t, eventToReport)
	<-reportInitialScan(t.Context(), eventToReport)
	require.Nil(t, w.takeFirstScanLocked())
	var event struct {
		Mode     string
		Sequence uint64
	}
	require.NoError(t, json.Unmarshal(out.Bytes(), &event))
	require.Equal(t, "exclusive", event.Mode)
	require.EqualValues(t, 42, event.Sequence)
}

func TestMVCCWALV2InspectionGenerationReport(t *testing.T) {
	for _, reported := range []bool{false, true} {
		w := &walV2Scrubber{}
		old := mvccWALRecoveryReceipt{Sequence: 42}
		w.completeInspectionLocked(old, "exclusive")
		if reported {
			require.NotNil(t, w.takeFirstScanLocked())
		}
		w.beginReplacementLocked()
		require.True(t, w.replacing)
		require.Nil(t, w.takeFirstScanLocked())
		require.Nil(t, w.firstScan)
		w.replacing = false
		require.Nil(t, w.takeFirstScanLocked())
		next := mvccWALRecoveryReceipt{}
		next.Binding.Generation[0] = 1
		w.completeInspectionLocked(next, "background")
		event := w.takeFirstScanLocked()
		require.NotNil(t, event)
		require.Equal(t, next, event.mvccWALRecoveryReceipt)
		require.Nil(t, w.takeFirstScanLocked())
	}
}

func TestMVCCWALV2InspectionSuffixAcrossCut(t *testing.T) {
	j, s := openObservedJournal(t)
	failed := make(chan error, 1)
	policy := walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 32 << 20, maxBytes: 1024}
	w := installManualWALV2Inspection(t, j, s, policy, failed)
	s.mu.Lock()
	defer s.mu.Unlock()
	require.NoError(t, s.beginTestScanAndAppend(t, w, "concurrent append"))
	require.NoError(t, s.finishScanLocked(false))
	require.Positive(t, w.debt)
	b := j.current.Boundary
	damageV2Entry(t, j, "concurrent append")
	original := wal.SegmentSizeBytes
	t.Cleanup(func() { wal.SegmentSizeBytes = original })
	wal.SegmentSizeBytes = b.LastRecordEnd
	err := s.saveLocked(nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+1, b.Term, strings.Repeat("x", 2048))})
	require.ErrorContains(t, err, "digest differs")
	require.NotEqual(t, b.LastSegment, j.current.Boundary.LastSegment)
	require.True(t, j.pending)
	require.Len(t, failed, 1)
}

// A full replay on an ordinary save or at every byte limit would reject
// the old prefix immediately. Only the full inspection should revisit it.
func TestMVCCWALV2InspectionSuffixPreservesFullDeadline(t *testing.T) {
	j, s := openObservedJournal(t)
	j.experimentalV2, j.allowV2 = false, true
	failed := make(chan error, 1)
	s.startInspection(walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 1, maxBytes: 1024}, func(err error) { failed <- err }, func(bool) {})
	t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.scrub
	start := w.lastVerified
	appendValue := func(value string) error {
		b := j.current.Boundary
		return s.saveLocked(nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+1, b.Term, value)})
	}
	const marker = "previously verified data"
	require.NoError(t, appendValue(marker+strings.Repeat("x", 2048)))
	require.Zero(t, w.debt)
	damageV2Entry(t, j, marker)
	require.NoError(t, appendValue("below limit"))
	require.Positive(t, w.debt)
	require.NoError(t, appendValue(strings.Repeat("y", 2048)))
	require.Zero(t, w.debt)
	require.Equal(t, start, w.lastVerified)
	require.Nil(t, w.firstScan)
	before := j.current
	w.lastVerified = time.Now().Add(-w.policy.maxAge)
	require.Error(t, appendValue("blocked"))
	require.Equal(t, before, j.current)
	require.True(t, j.pending)
	require.Len(t, failed, 1)
}

type walV2FrameProbe struct {
	mvccWALV2Writer
	probe func()
}

func (p walV2FrameProbe) SaveObservedFrom(state *raftpb.HardState, entries []*raftpb.Entry, previous *raftpb.HardState, last uint64, observe func(string, int64, int64, []byte, []byte) error) error {
	return p.mvccWALV2Writer.SaveObservedFrom(state, entries, previous, last, func(name string, offset, typ int64, data, frame []byte) error {
		err := observe(name, offset, typ, data, frame)
		p.probe()
		return err
	})
}

func TestMVCCWALV2InspectionPausesBeforeSync(t *testing.T) {
	j, s := openObservedJournal(t)
	e := &Engine{closeCh: make(chan struct{})}
	s.startInspection(walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 1, maxBytes: 1024}, e.quarantineWALV2, e.walV2Checking.Store)
	t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
	b := j.current.Boundary
	require.NoError(t, s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+1, b.Term, strings.Repeat("a", 600))}))
	require.False(t, e.walV2AdmissionPaused())
	s.mu.Lock()
	defer s.mu.Unlock()
	writer, ok := any(s.w).(mvccWALV2Writer)
	require.True(t, ok)
	lastFull := s.scrub.lastVerified
	paused := false
	framePaused := false
	probe := walV2FrameProbe{writer, func() { framePaused = e.walV2AdmissionPaused() }}
	wrapped := walV2FaultDuringSync{probe, func() { paused = e.walV2AdmissionPaused() }}
	require.NoError(t, s.saveInspectedV2(nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+2, b.Term, strings.Repeat("b", 600))}, wrapped))
	require.True(t, framePaused)
	require.True(t, paused)
	require.False(t, e.walV2AdmissionPaused())
	require.Nil(t, s.scrub.firstScan, "a suffix cannot qualify the replica")
	require.Equal(t, lastFull, s.scrub.lastVerified)
	require.Zero(t, s.scrub.debt)
	s.scrub.lastVerified = time.Now().Add(-s.scrub.policy.maxAge)
	require.NoError(t, s.checkBudgetLocked(t.Context(), nil))
	require.NotNil(t, s.scrub.firstScan)
	require.Equal(t, "exclusive", s.scrub.firstScan.mode)
	require.Equal(t, j.current.Sequence, s.scrub.firstScan.Sequence)
}

func TestMVCCWALV2InspectionBudgets(t *testing.T) {
	for _, mode := range []string{"age", "bytes", "cut"} {
		t.Run(mode, func(t *testing.T) {
			j, s := openObservedJournal(t)
			policy := walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 1, maxBytes: 1 << 20}
			if mode == "age" {
				policy.maxAge = 150 * time.Millisecond
			} else {
				policy.maxBytes = 1024
			}
			var checks atomic.Int64
			var busy atomic.Bool
			failed := make(chan error, 1)
			s.startInspection(policy, func(e error) { failed <- e }, func(check bool) {
				busy.Store(check)
				if check {
					checks.Add(1)
				}
			})
			t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
			b := j.current.Boundary
			// The asynchronous read is deliberately too slow to meet the budget.
			require.True(t, s.inspectOnce(t.Context(), s.scrub, true))
			if mode != "age" {
				require.NoError(t, s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+1, b.Term, "small")}))
				require.NoError(t, s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+2, b.Term, "second")}))
				s.mu.Lock()
				debt, after := s.scrub.debt, j.current.Boundary
				s.mu.Unlock()
				require.Equal(t, b.LastSegment, after.LastSegment)
				require.Greater(t, after.LastRecordEnd, b.LastRecordEnd)
				require.EqualValues(t, after.LastRecordEnd-b.LastRecordEnd, debt)
				require.Zero(t, checks.Load())
				if mode == "cut" {
					orig := wal.SegmentSizeBytes
					t.Cleanup(func() { wal.SegmentSizeBytes = orig })
					wal.SegmentSizeBytes = after.LastRecordEnd
				}
				require.NoError(t, s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(after.Last+1, b.Term, strings.Repeat("x", 2048))}))
				if mode == "cut" {
					require.NotEqual(t, after.LastSegment, j.current.Boundary.LastSegment)
				}
				require.EqualValues(t, 1, checks.Load())
			}
			require.Eventually(t, func() bool { return checks.Load() > 0 && !busy.Load() }, 4*time.Second, time.Millisecond)
			s.mu.Lock()
			defer s.mu.Unlock()
			require.Nil(t, s.scrub.active)
			require.Zero(t, s.scrub.debt)
			require.Empty(t, failed)
			require.False(t, j.pending)
		})
	}
}

func TestMVCCWALV2InspectionCheckpointDrainsReader(t *testing.T) {
	j, s := openObservedJournal(t)
	b := j.current.Boundary
	i := b.Commit + 1
	require.NoError(t, s.Save(&raftpb.HardState{Term: proto.Uint64(b.Term + 1), Commit: proto.Uint64(i)}, []*raftpb.Entry{testMVCCWALEntry(i, b.Term+1, "base")}))
	failed := make(chan error, 1)
	s.startInspection(walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 1, maxBytes: 1 << 20}, func(err error) { failed <- err }, func(bool) {})
	t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
	require.True(t, s.inspectOnce(t.Context(), s.scrub, true))
	s.mu.Lock()
	job := s.scrub.active
	s.mu.Unlock()
	require.NotNil(t, job)
	require.NoError(t, s.SaveSnap(&raftpb.Snapshot{Metadata: testSnapshotMetadata(i, b.Term+1, []uint64{1}), Data: []byte("base")}))
	select {
	case <-job.finished:
	default:
		t.Fatal("checkpoint left the old reader running")
	}
	require.Empty(t, job.pin.segments)
	require.Empty(t, failed)
	require.NoError(t, s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(i+1, b.Term+1, "after checkpoint")}))
}

func TestMVCCWALV2InspectionMovingHeadChecksPaddingWithoutCreditingAppends(t *testing.T) {
	j, s := openObservedJournal(t)
	failed := make(chan error, 1)
	policy := walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 32 << 20, maxBytes: 32 << 20}
	w := installManualWALV2Inspection(t, j, s, policy, failed)
	s.mu.Lock()
	defer s.mu.Unlock()
	start := w.lastVerified
	before := j.current.Boundary
	require.NoError(t, s.beginTestScanAndAppend(t, w, "concurrent append"))
	pinnedAt := w.active.started
	require.True(t, pinnedAt.After(start))
	require.NoError(t, s.finishScanLocked(false))
	require.Equal(t, pinnedAt, w.lastVerified)
	event := w.takeFirstScanLocked()
	require.NotNil(t, event)
	require.Equal(t, "background", event.mode)
	require.Equal(t, before, event.Boundary)
	require.Equal(t, before.LastSegment, j.current.Boundary.LastSegment)
	require.EqualValues(t, j.current.Boundary.LastRecordEnd-before.LastRecordEnd, w.debt)
	expected := j.current
	b := expected.Boundary
	f, err := os.OpenFile(filepath.Join(j.dir, walDirName, b.LastSegment), os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte{1}, b.LastRecordEnd+1024)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	w.lastVerified = time.Now().Add(-policy.maxAge)
	require.Error(t, s.saveLocked(nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+1, b.Term, "must not write")}))
	require.Equal(t, expected, j.current)
	require.True(t, j.pending)
	require.Len(t, failed, 1)
}

func TestMVCCWALV2InspectionLateMovingHeadCannotClearDeadline(t *testing.T) {
	for _, tc := range []struct {
		name              string
		damaged, reported bool
	}{
		{name: "intact"},
		{name: "damaged append", damaged: true},
		{name: "damaged append after first report", damaged: true, reported: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j, s := openObservedJournal(t)
			failed := make(chan error, 1)
			e := &Engine{}
			policy := walV2InspectionPolicy{maxAge: time.Minute, rate: 32 << 20, maxBytes: 32 << 20, deadline: &e.walV2Deadline}
			w := installManualWALV2Inspection(t, j, s, policy, failed)
			w.checking = e.walV2Checking.Store
			var first *walV2CompletedInspection
			s.mu.Lock()
			func() {
				defer s.mu.Unlock()
				if tc.reported {
					require.NoError(t, s.beginTestScanAndAppend(t, w, "initial append"))
					require.NoError(t, s.finishScanLocked(false))
					first = w.takeFirstScanLocked()
					require.NotNil(t, first)
					require.Equal(t, "background", first.mode)
				}
				require.NoError(t, s.beginTestScanAndAppend(t, w, "concurrent append"))
				require.True(t, w.active.pin.paddingVerified)
				require.Less(t, w.active.afterPin, policy.maxBytes)
				if tc.damaged {
					damageV2Entry(t, j, "concurrent append")
				}
				w.recordVerified(time.Now().Add(-policy.maxAge))
				require.True(t, e.walV2AdmissionPaused())
			}()
			if tc.damaged {
				require.False(t, s.inspectOnce(t.Context(), w, false))
				require.True(t, j.pending)
				require.True(t, e.walV2AdmissionPaused())
				require.Same(t, first, w.firstScan)
				require.Len(t, failed, 1)
				return
			}
			require.True(t, s.inspectOnce(t.Context(), w, false))
			require.False(t, e.walV2AdmissionPaused())
			require.NotNil(t, w.firstScan)
			require.Equal(t, "exclusive", w.firstScan.mode)
			require.Equal(t, j.current, w.firstScan.mvccWALRecoveryReceipt)
			require.Zero(t, w.debt)
			require.Empty(t, failed)
		})
	}
}

func TestMVCCWALV2InspectionDoesNotCreditNewPadding(t *testing.T) {
	j, s := openObservedJournal(t)
	e := &Engine{}
	failed := make(chan error, 1)
	policy := walV2InspectionPolicy{maxAge: time.Minute, rate: 32 << 20, maxBytes: 32 << 20, deadline: &e.walV2Deadline}
	w := installManualWALV2Inspection(t, j, s, policy, failed)
	s.mu.Lock()
	defer s.mu.Unlock()
	previousVerification := w.lastVerified
	previousDeadline := *e.walV2Deadline.Load()
	require.NoError(t, s.beginTestScanAndAppend(t, w, "concurrent append"))
	job := w.active
	require.True(t, job.pin.paddingVerified)
	require.Positive(t, job.afterPin)
	active := job.pin.active()
	require.Equal(t, active.name, j.current.Boundary.LastSegment)
	require.NoError(t, os.Truncate(filepath.Join(j.dir, walDirName, active.name), active.info.Size()+4096))

	require.NoError(t, s.finishScanLocked(false))
	require.False(t, job.pin.paddingVerified)
	require.Equal(t, previousVerification, w.lastVerified)
	require.Equal(t, previousDeadline, *e.walV2Deadline.Load())
	require.Nil(t, w.firstScan)
	require.Equal(t, job.afterPin, w.debt)
	require.Empty(t, failed)
}

func TestMVCCWALV2InspectionCreditsAnAppendAtEOF(t *testing.T) {
	j, s := openObservedJournal(t)
	failed := make(chan error, 1)
	policy := walV2InspectionPolicy{maxAge: time.Minute, rate: 32 << 20, maxBytes: 32 << 20}
	w := installManualWALV2Inspection(t, j, s, policy, failed)
	s.mu.Lock()
	defer s.mu.Unlock()
	before := j.current
	path := filepath.Join(j.dir, walDirName, before.Boundary.LastSegment)
	require.NoError(t, os.Truncate(path, before.Boundary.LastRecordEnd))
	require.NoError(t, s.beginTestScanAndAppend(t, w, "concurrent append"))
	job := w.active
	after := j.current.Boundary
	require.Equal(t, before.Boundary.LastSegment, after.LastSegment)
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, after.LastRecordEnd, info.Size())
	require.Greater(t, info.Size(), job.pin.active().info.Size())

	require.NoError(t, s.finishScanLocked(false))
	require.True(t, job.pin.paddingVerified)
	require.Equal(t, job.started, w.lastVerified)
	require.NotNil(t, w.firstScan)
	require.Equal(t, "background", w.firstScan.mode)
	require.Equal(t, before, w.firstScan.mvccWALRecoveryReceipt)
	require.Positive(t, w.debt)
	require.Equal(t, job.afterPin, w.debt)
	require.Empty(t, failed)
}

func TestMVCCWALV2InspectionRechecksReceiptBeforeCredit(t *testing.T) {
	j, s := openObservedJournal(t)
	failed := make(chan error, 1)
	policy := walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 32 << 20, maxBytes: 32 << 20}
	w := installManualWALV2Inspection(t, j, s, policy, failed)
	s.mu.Lock()
	defer s.mu.Unlock()
	require.NoError(t, s.beginTestScanAndAppend(t, w, "concurrent append"))
	tampered := j.current
	tampered.Tag[0] ^= 1
	require.NoError(t, writeMVCCWALJournalRecord(j.dir, mvccWALCommitFile, tampered))
	require.ErrorContains(t, s.finishScanLocked(false), "on-disk WAL receipt differs")
	require.True(t, j.pending)
	require.Len(t, failed, 1)
}

// These tests split scan completion from publication. They drive the scan
// without the timer worker, which could otherwise publish it between steps.
func installManualWALV2Inspection(t *testing.T, j *mvccWALJournal, s *nativeRaftStorage, policy walV2InspectionPolicy, failed chan<- error) *walV2Scrubber {
	t.Helper()
	w := &walV2Scrubber{policy: policy, quarantine: func(err error) { failed <- err }, checking: func(bool) {}}
	w.recordVerified(time.Now())
	w.setRecoveredPrefix(j)
	s.scrub, j.inspection = w, w
	t.Cleanup(func() {
		s.mu.Lock()
		_ = s.drainScrubLocked()
		s.mu.Unlock()
		require.NoError(t, s.Close())
	})
	return w
}

func (s *nativeRaftStorage) beginTestScanAndAppend(t *testing.T, w *walV2Scrubber, value string) error {
	t.Helper()
	require.True(t, s.beginScanLocked(t.Context(), w))
	job := w.active
	b := s.mvccJournal.current.Boundary
	require.NoError(t, s.saveLocked(nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+1, b.Term, value)}))
	s.mu.Unlock()
	defer s.mu.Lock()
	select {
	case <-job.finished:
		return job.err
	case <-time.After(10 * time.Second):
		t.Fatal("reader did not finish after the append")
	}
	return nil
}

// A scan that starts just after Release should not postpone cleanup until
// the next checkpoint. Keep every segment of the pinned and live windows.
func TestMVCCWALV2InspectionAllowsRetiredSegmentPurge(t *testing.T) {
	j, s := openObservedJournal(t)
	original := wal.SegmentSizeBytes
	t.Cleanup(func() { wal.SegmentSizeBytes = original })
	wal.SegmentSizeBytes = 4 << 10
	before := j.current.Boundary
	last := before.Commit + 6
	for i := before.Commit + 1; i <= last; i++ {
		state := &raftpb.HardState{Term: new(before.Term), Vote: new(before.Vote), Commit: new(i)}
		require.NoError(t, s.Save(state, []*raftpb.Entry{testMVCCWALEntry(i, before.Term, strings.Repeat("data", 4<<10))}))
	}
	snap := &raftpb.Snapshot{Metadata: testSnapshotMetadata(last, before.Term, []uint64{1}), Data: []byte("new base")}
	require.NoError(t, s.SaveSnap(snap))
	require.NoError(t, s.Release(snap))
	after := j.current.Boundary
	require.Greater(t, after.FirstSegment, before.FirstSegment)
	failed := make(chan error, 1)
	s.startInspection(walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 1, maxBytes: 32 << 20}, func(err error) { failed <- err }, func(bool) {})
	t.Cleanup(func() { s.stopInspection(); require.NoError(t, s.Close()) })
	require.True(t, s.inspectOnce(t.Context(), s.scrub, true))
	dir := filepath.Join(j.dir, walDirName)
	require.FileExists(t, filepath.Join(dir, before.FirstSegment))
	require.NoError(t, purgeWALAfterCheckpoint(s, dir, 1))
	require.NoFileExists(t, filepath.Join(dir, before.FirstSegment))
	s.mu.Lock()
	defer s.mu.Unlock()
	require.NotNil(t, s.scrub.active)
	require.NoError(t, s.scrub.active.pin.checkPaths(j))
	require.Empty(t, failed)
}

func TestMVCCWALV2InspectionRetriesOnlyDisappearingSnapshots(t *testing.T) {
	base := mvccWALRecoveryBoundary{Commit: 41}
	_, _, missing := readBaselineSnapshotCandidate(t.Context(), filepath.Join(t.TempDir(), "old.snap"), nil)
	require.ErrorIs(t, missing, os.ErrNotExist)
	for _, tc := range []struct {
		name          string
		first, second error
		observed      mvccWALRecoveryBoundary
		reads         int
	}{
		{"retention", missing, nil, base, 2},
		{"persistent", missing, missing, base, 2},
		{"changed base", missing, nil, mvccWALRecoveryBoundary{Commit: 42}, 2},
		{"missing WAL", &os.PathError{Op: "open", Path: "log.wal", Err: os.ErrNotExist}, nil, base, 1},
		{"permission", &os.PathError{Op: "open", Path: "old.snap", Err: os.ErrPermission}, nil, base, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			err := compareWALV2Boundary(base, func() (mvccWALRecoveryBoundary, error) {
				reads++
				require.LessOrEqual(t, reads, tc.reads)
				if reads == 1 {
					return base, tc.first
				}
				return tc.observed, tc.second
			})
			require.Equal(t, tc.reads, reads)
			switch {
			case tc.reads == 1:
				require.ErrorIs(t, err, tc.first)
			case tc.second != nil:
				require.ErrorIs(t, err, tc.second)
			case tc.observed != base:
				require.ErrorContains(t, err, "disagree")
			default:
				require.NoError(t, err)
			}
		})
	}
}

type stalledInspectionSink struct {
	started chan struct{}
	release chan struct{}
}

func (sink stalledInspectionSink) Write(b []byte) (int, error) {
	select {
	case sink.started <- struct{}{}:
	default:
	}
	<-sink.release
	return len(b), nil
}

func TestMVCCWALV2InspectionSlowLogDoesNotBlockStorage(t *testing.T) {
	sink := stalledInspectionSink{make(chan struct{}, 1), make(chan struct{})}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(sink, nil)))
	defer slog.SetDefault(previous)
	defer close(sink.release)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := &walV2Scrubber{policy: walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour}, lastVerified: time.Now(), cancel: cancel, done: make(chan struct{})}
	w.completeInspectionLocked(mvccWALRecoveryReceipt{}, "exclusive")
	s := &nativeRaftStorage{scrub: w, mvccJournal: &mvccWALJournal{}}
	go s.runInspection(ctx, w)
	select {
	case <-sink.started:
	case <-time.After(3 * time.Second):
		t.Fatal("no initial log event")
	}
	stopped := make(chan struct{})
	go func() {
		s.mu.Lock()
		if !w.reported {
			t.Error("event was not claimed before the sink ran")
		}
		s.mu.Unlock()
		s.stopInspection()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("log sink blocked storage or shutdown")
	}
}

func TestMVCCWALV2InspectionStopCancelsExclusiveCheck(t *testing.T) {
	j, s := openObservedJournal(t)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	paused := make(chan struct{})
	start := time.Now().Add(-2 * time.Minute)
	w := &walV2Scrubber{policy: walV2InspectionPolicy{interval: time.Hour, maxAge: time.Minute, maxBytes: 1024}, lastVerified: start, cancel: cancel, done: make(chan struct{}), checking: func(v bool) {
		if v {
			close(paused)
			<-ctx.Done()
		}
	}, quarantine: func(err error) { t.Errorf("unexpected quarantine: %v", err) }}
	s.scrub = w
	go s.runInspection(ctx, w)
	select {
	case <-paused:
	case <-time.After(3 * time.Second):
		t.Fatal("exclusive check never started")
	}
	go s.stopInspection()
	select {
	case <-w.done:
	case <-time.After(3 * time.Second):
		t.Fatal("cancellation waited on the storage lock")
	}
	require.False(t, j.pending)
	require.NoError(t, w.failure())
	require.True(t, w.paused)
	require.Nil(t, w.firstScan)
	require.Equal(t, start, w.lastVerified)
}

func TestMVCCWALV2InspectionCancellationAtCompletion(t *testing.T) {
	j, s := openObservedJournal(t)
	failed := make(chan error, 1)
	policy := walV2InspectionPolicy{interval: time.Hour, maxAge: time.Hour, rate: 32 << 20, maxBytes: 32 << 20}
	w := installManualWALV2Inspection(t, j, s, policy, failed)
	s.mu.Lock()
	defer s.mu.Unlock()
	require.NoError(t, s.beginTestScanAndAppend(t, w, "concurrent append"))
	prefix, debt, start := w.bytePrefix, w.debt, w.lastVerified
	job := w.active
	// The worker passed its shutdown check. Close cancels the scan
	// after the read returned, just before the final path checks.
	job.cancel()
	require.NoError(t, s.finishScanLocked(false))
	require.Nil(t, w.active)
	require.Empty(t, job.pin.segments)
	require.Equal(t, prefix, w.bytePrefix)
	require.Equal(t, debt, w.debt)
	require.Equal(t, start, w.lastVerified)
	require.Nil(t, w.firstScan)
	require.False(t, j.pending)
	require.Empty(t, failed)
}
