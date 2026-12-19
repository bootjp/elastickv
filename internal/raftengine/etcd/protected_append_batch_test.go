package etcd

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

type appendBatchTestFSM struct{ raftengine.StateMachine }

func (*appendBatchTestFSM) IsAppendBatchPayload(payload []byte) bool {
	return bytes.HasPrefix(payload, []byte("batch-data-"))
}

type appendBatchSaveGate struct {
	etcdstorage.Storage
	entered    chan []uint64
	release    chan struct{}
	saves      atomic.Int32
	failure    error
	afterWrite bool
}

func (g *appendBatchSaveGate) Save(state *raftpb.HardState, entries []*raftpb.Entry) error {
	if len(entries) != 0 {
		indexes := make([]uint64, len(entries))
		for i, entry := range entries {
			indexes[i] = entry.GetIndex()
		}
		g.saves.Add(1)
		g.entered <- indexes
		<-g.release
	}
	if g.failure != nil && !g.afterWrite {
		return g.failure
	}
	if err := g.Storage.Save(state, entries); err != nil {
		return err
	}
	return g.failure
}

func appendBatchFixture(t *testing.T) (*Engine, *peersession.Owner, pb.EtcdRaftClient) {
	t.Helper()
	e, owner, client := protectedQueueFixture(t)
	e.raftCutoverIndex = orInertCutover(nil)
	e.fsm = &appendBatchTestFSM{StateMachine: e.fsm}
	heartbeat := peerDecoderWire(t, raftpb.MsgHeartbeat, 2, 1)
	_, err := client.Send(t.Context(), &pb.EtcdRaftMessage{Message: heartbeat})
	require.NoError(t, err)
	e.handleProtectedStep(<-e.protectedPriorityStepCh)
	require.NoError(t, e.drainReady())
	require.Equal(t, uint64(2), e.rawNode.BasicStatus().Lead)
	for _, queues := range e.peerDispatchers {
		for _, queue := range []chan dispatchRequest{queues.normal, queues.heartbeat, queues.readIndexResp} {
			for len(queue) != 0 {
				request := <-queue
				require.NoError(t, request.Close())
			}
		}
	}
	e.groupID = 1
	e.nativeConfigurationIndex = 1
	e.nativeAdmission = &recordingAdmission{}
	return e, owner, client
}

func enqueueBatchAppend(t *testing.T, client pb.EtcdRaftClient, index uint64, change func(*raftpb.Message)) {
	t.Helper()
	message := &raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(2), To: proto.Uint64(1),
		Term: proto.Uint64(1), LogTerm: proto.Uint64(1), Index: proto.Uint64(index - 1), Commit: proto.Uint64(1),
		Entries: []*raftpb.Entry{{Type: raftpb.EntryNormal.Enum(), Term: proto.Uint64(1), Index: proto.Uint64(index),
			Data: encodeProposalEnvelope(index, []byte(fmt.Sprintf("batch-data-%d", index)))}}}
	if change != nil {
		change(message)
	}
	wire, err := proto.Marshal(message)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err = client.Send(ctx, &pb.EtcdRaftMessage{Message: wire})
	require.NoError(t, err)
}

type appendBatchSaveCase struct {
	signed          bool
	name            string
	failure         error
	afterWrite      bool
	expectedEntries int
}

func TestProtectedAppendBatchSharesDurableSaveWithoutEarlyAck(t *testing.T) {
	failure := errors.New("injected WAL Save failure")
	for _, tc := range []appendBatchSaveCase{
		{name: "success", expectedEntries: 4},
		{name: "signed", signed: true, expectedEntries: 4},
		{name: "pre-write-failure", failure: failure},
		{name: "post-write-failure", failure: failure, afterWrite: true, expectedEntries: 4},
	} {
		t.Run(tc.name, func(t *testing.T) { testProtectedAppendSharedSave(t, tc) })
	}
}

func batchSigner(t *testing.T, e *Engine) func(*raftpb.Message) {
	t.Helper()
	pub1, key1, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	pub2, key2, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	keys := map[uint64][]byte{1: pub1, 2: pub2}
	e.peerMVCCAuth, err = NewMVCCPeerAuthentication(1, [16]byte{3}, 1, key1, keys)
	require.NoError(t, err)
	e.mvccPeerView.Store(&mvccPeerParticipationView{configuration: e.currentConfigIndex(), conf: e.mvccPeerConf.Load()})
	sender, err := NewMVCCPeerAuthentication(1, [16]byte{3}, 2, key2, keys)
	require.NoError(t, err)
	return func(msg *raftpb.Message) {
		signed, err := sender.sign(*msg, mvccPeerParticipation{}, [32]byte{})
		require.NoError(t, err)
		msg.Context = signed.Context
	}
}

func testProtectedAppendSharedSave(t *testing.T, tc appendBatchSaveCase) {
	t.Helper()
	e, _, client := appendBatchFixture(t)
	dir := t.TempDir()
	log := zap.NewNop()
	w, err := wal.Create(log, filepath.Join(dir, "wal"), nil)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "snap"), 0o700))
	disk := etcdstorage.NewStorage(log, w, snap.New(log, filepath.Join(dir, "snap")))
	var closeOnce sync.Once
	closeDisk := func() { closeOnce.Do(func() { require.NoError(t, disk.Close()) }) }
	t.Cleanup(closeDisk)
	initial, err := e.storage.Snapshot()
	require.NoError(t, err)
	require.NoError(t, disk.SaveSnap(initial))
	require.NoError(t, disk.Save(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(1)}, nil))
	gate := &appendBatchSaveGate{Storage: disk, entered: make(chan []uint64, 8), release: make(chan struct{}), failure: tc.failure, afterWrite: tc.afterWrite}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(gate.release) }) }
	t.Cleanup(release)
	e.persist = gate
	var change func(*raftpb.Message)
	if tc.signed {
		change = batchSigner(t, e)
	}
	for index := uint64(2); index <= 5; index++ {
		enqueueBatchAppend(t, client, index, change)
	}
	ok, err := e.handleBlockingEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, e.protectedStepCh, "already-queued safe appends must share the next Ready")
	done := make(chan error, 1)
	go func() { done <- e.drainReady() }()
	select {
	case indexes := <-gate.entered:
		require.Equal(t, []uint64{2, 3, 4, 5}, indexes)
	case <-time.After(5 * time.Second):
		t.Fatal("batched Ready did not reach durable Save")
	}
	queue := e.peerDispatchers[2].normal
	require.Empty(t, queue, "no covering ACK may escape while WAL Save is held")
	release()
	select {
	case err := <-done:
		require.ErrorIs(t, err, gate.failure)
	case <-time.After(5 * time.Second):
		t.Fatal("durable batch did not complete")
	}
	require.Equal(t, int32(1), gate.saves.Load())
	admission, ok := e.nativeAdmission.(*recordingAdmission)
	require.True(t, ok)
	require.Len(t, admission.checks, 4, "every append crosses native admission independently")
	for _, request := range admission.checks {
		require.Equal(t, raftengine.NativePeerStep, request.Operation)
		require.Equal(t, uint64(1), request.SessionGeneration)
	}
	assertProtectedAppendResponses(t, e, tc.failure != nil)
	closeDisk()
	recovered, err := wal.Open(log, filepath.Join(dir, "wal"), &walpb.Snapshot{Index: proto.Uint64(1), Term: proto.Uint64(1)})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, recovered.Close()) })
	_, _, entries, err := recovered.ReadAll()
	require.NoError(t, err)
	require.Len(t, entries, tc.expectedEntries)
	for i, entry := range entries {
		require.Equal(t, uint64(i+2), entry.GetIndex())
		id, payload, valid := decodeProposalEnvelope(entry.GetData())
		require.True(t, valid)
		require.Equal(t, entry.GetIndex(), id)
		require.Equal(t, []byte(fmt.Sprintf("batch-data-%d", id)), payload)
	}
}

func assertProtectedAppendResponses(t *testing.T, e *Engine, fail bool) {
	t.Helper()
	queue := e.peerDispatchers[2].normal
	if fail {
		require.Empty(t, queue, "failed durability cannot produce an ACK")
		require.Equal(t, uint64(1), e.applied)
	} else {
		require.Len(t, queue, 4, "each accepted append keeps its own response")
		for index := uint64(2); index <= 5; index++ {
			request := <-queue
			require.Equal(t, raftpb.MsgAppResp, request.msg.GetType())
			require.Equal(t, index, request.msg.GetIndex())
			require.NoError(t, request.Close())
		}
	}
}

func TestProtectedAppendBatchStopsAtBoundary(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*raftpb.Message)
	}{
		{"commit", func(m *raftpb.Message) { m.Commit = proto.Uint64(2) }},
		{"term", func(m *raftpb.Message) { m.Term = proto.Uint64(2); m.Entries[0].Term = proto.Uint64(2) }},
		{"control", func(m *raftpb.Message) { m.Entries[0].Data = encodeProposalEnvelope(3, []byte("control")) }},
		{"membership", func(m *raftpb.Message) { m.Entries[0].Type = raftpb.EntryConfChange.Enum() }},
		{"previous term", func(m *raftpb.Message) { m.LogTerm = proto.Uint64(2) }},
		{"gap", func(m *raftpb.Message) { m.Index = proto.Uint64(9); m.Entries[0].Index = proto.Uint64(10) }},
		{"ciphertext boundary", func(m *raftpb.Message) { m.Entries[0].Data = []byte("opaque ciphertext") }},
		{"byte limit", func(m *raftpb.Message) {
			m.Entries[0].Data = encodeProposalEnvelope(3, append([]byte("batch-data-"), make([]byte, protectedAppendBatchBytes)...))
		}},
		{"entry limit", func(m *raftpb.Message) {
			for i := uint64(4); i <= protectedAppendBatchEntries+3; i++ {
				entry := proto.CloneOf(m.Entries[0])
				entry.Index = proto.Uint64(i)
				m.Entries = append(m.Entries, entry)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, client := appendBatchFixture(t)
			enqueueBatchAppend(t, client, 2, nil)
			enqueueBatchAppend(t, client, 3, tc.edit)
			enqueueBatchAppend(t, client, 4, nil)
			ok, err := e.handleBlockingEvent(nil)
			require.NoError(t, err)
			require.True(t, ok)
			require.Len(t, e.protectedStepCh, 1)
			require.NotNil(t, e.pendingProtectedStep, "a boundary remains first in the normal FIFO")
			rd := e.rawNode.Ready()
			require.Len(t, rd.Entries, 1)
			require.Equal(t, uint64(2), rd.Entries[0].GetIndex())
			require.Empty(t, rd.CommittedEntries)
		})
	}
}

func TestProtectedAppendBatchRevalidatesEveryAdmission(t *testing.T) {
	for _, nativeDenied := range []bool{false, true} {
		name := "session-revoked"
		if nativeDenied {
			name = "native-denied"
		}
		t.Run(name, func(t *testing.T) {
			e, owner, client := appendBatchFixture(t)
			for index := uint64(2); index <= 5; index++ {
				enqueueBatchAppend(t, client, index, nil)
			}
			checks := 0
			e.nativeAdmission = &recordingAdmission{check: func(_ context.Context, request raftengine.NativeRequest) error {
				require.Equal(t, raftengine.NativePeerStep, request.Operation)
				require.NotZero(t, request.SessionGeneration)
				checks++
				if checks == 2 {
					if nativeDenied {
						return errors.New("native authority revoked")
					}
					owner.SuspendGroup(1)
				}
				return nil
			}}
			ok, err := e.handleBlockingEvent(nil)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, 2, checks)
			require.Len(t, e.protectedStepCh, 2, "no further request is consumed after denial")
			require.Nil(t, e.pendingProtectedStep)
			rd := e.rawNode.Ready()
			require.Len(t, rd.Entries, 1, "a fresh receipt is required before every Step")
			require.Equal(t, uint64(2), rd.Entries[0].GetIndex())
		})
	}
}

func TestProtectedAppendBatchACKCapacity(t *testing.T) {
	for _, lanes := range []bool{false, true} {
		for _, free := range []int{1, 2} {
			t.Run(fmt.Sprintf("lanes=%t/free=%d", lanes, free), func(t *testing.T) {
				e, _, client := appendBatchFixture(t)
				e.dispatcherLanesEnabled = lanes
				queue := make(chan dispatchRequest, 4)
				if lanes {
					e.peerDispatchers[2].replication = queue
				} else {
					e.peerDispatchers[2].normal = queue
				}
				occupied := cap(queue) - free
				for range occupied {
					queue <- dispatchRequest{}
				}
				for index := uint64(2); index <= 4; index++ {
					enqueueBatchAppend(t, client, index, nil)
				}
				ok, err := e.handleBlockingEvent(nil)
				require.NoError(t, err)
				require.True(t, ok)
				require.NoError(t, e.drainReady())
				require.Len(t, e.protectedStepCh, 3-free)
				require.Len(t, queue, cap(queue))
				for range occupied {
					<-queue
				}
				for i := range free {
					ack := <-queue
					require.Equal(t, raftpb.MsgAppResp, ack.msg.GetType())
					require.EqualValues(t, 2+i, ack.msg.GetIndex())
					require.NoError(t, ack.Close())
				}
			})
		}
	}
}

func TestProtectedAppendBatchMessageBound(t *testing.T) {
	e, _, client := appendBatchFixture(t)
	e.protectedStepCh = make(chan protectedStep, 64)
	for index := uint64(2); index <= protectedAppendBatchMessages+5; index++ {
		enqueueBatchAppend(t, client, index, nil)
	}
	ok, err := e.handleBlockingEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, e.protectedStepCh, 4)
	require.Nil(t, e.pendingProtectedStep)
	require.Len(t, e.rawNode.Ready().Entries, protectedAppendBatchMessages)
}

func TestProtectedAppendBatchBoundaryPreservesFIFO(t *testing.T) {
	e, _, client := appendBatchFixture(t)
	enqueueBatchAppend(t, client, 2, nil)
	enqueueBatchAppend(t, client, 3, func(m *raftpb.Message) { m.Commit = proto.Uint64(2) })
	enqueueBatchAppend(t, client, 4, nil)
	ok, err := e.handleBlockingEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, e.drainReady())
	require.NotNil(t, e.pendingProtectedStep)
	ok, err = e.handleEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Nil(t, e.pendingProtectedStep)
	require.Len(t, e.protectedStepCh, 1, "later data cannot overtake the deferred boundary")
	require.NoError(t, e.drainReady())
	require.Equal(t, uint64(2), e.applied)
}

func TestProtectedAppendBatchFallback(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Engine)
	}{
		{"unknown FSM", func(e *Engine) { e.fsm = &testStateMachine{} }},
		{"missing native admission", func(e *Engine) { e.nativeAdmission = nil }},
		{"unapplied commit", func(e *Engine) { e.applied = 0 }},
		{"pending membership", func(e *Engine) { e.markPendingConfChange(2) }},
		{"snapshot transition", func(e *Engine) { e.snapshotTransition.Store(true) }},
		{"encryption cutover", func(e *Engine) { e.raftCutoverIndex = func() uint64 { return 1 } }},
		{"missing cutover", func(e *Engine) { e.raftCutoverIndex = nil }},
		{"read waiting", func(e *Engine) { e.readCh = make(chan readRequest, 1); e.readCh <- readRequest{} }},
		{"admin waiting", func(e *Engine) { e.adminCh = make(chan adminRequest, 1); e.adminCh <- adminRequest{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, client := appendBatchFixture(t)
			for index := uint64(2); index <= 4; index++ {
				enqueueBatchAppend(t, client, index, nil)
			}
			first := <-e.protectedStepCh
			tc.edit(e)
			e.handleProtectedAppendQueue(first, nil)
			require.Len(t, e.protectedStepCh, 2)
			require.Nil(t, e.pendingProtectedStep)
			require.Len(t, e.rawNode.Ready().Entries, 1)
		})
	}
}

func TestProtectedAppendBatchYieldsToNewPriorityWork(t *testing.T) {
	e, _, client := appendBatchFixture(t)
	e.priorityStepCh = make(chan raftpb.Message, 1)
	checks := 0
	e.nativeAdmission = &recordingAdmission{check: func(context.Context, raftengine.NativeRequest) error {
		checks++
		e.priorityStepCh <- raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(2), To: proto.Uint64(1), Term: proto.Uint64(1)}
		return nil
	}}
	for index := uint64(2); index <= 4; index++ {
		enqueueBatchAppend(t, client, index, nil)
	}
	ok, err := e.handleBlockingEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 1, checks)
	require.Len(t, e.priorityStepCh, 1)
	require.Len(t, e.protectedStepCh, 2)
	require.Len(t, e.rawNode.Ready().Entries, 1)
}

func TestProtectedAppendBatchAggregateEntryLimit(t *testing.T) {
	e, _, client := appendBatchFixture(t)
	for start := uint64(2); start < 82; start += 16 {
		enqueueBatchAppend(t, client, start, func(m *raftpb.Message) {
			for index := start + 1; index < start+16; index++ {
				entry := proto.CloneOf(m.Entries[0])
				entry.Index = proto.Uint64(index)
				entry.Data = encodeProposalEnvelope(index, []byte("batch-data-value"))
				m.Entries = append(m.Entries, entry)
			}
		})
	}
	ok, err := e.handleBlockingEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, e.protectedStepCh, 1)
	require.Nil(t, e.pendingProtectedStep)
	require.Len(t, e.rawNode.Ready().Entries, protectedAppendBatchEntries)
}

func TestProtectedAppendBatchAggregateByteLimit(t *testing.T) {
	e, _, client := appendBatchFixture(t)
	for index := uint64(2); index <= 6; index++ {
		enqueueBatchAppend(t, client, index, func(m *raftpb.Message) {
			m.Entries[0].Data = encodeProposalEnvelope(index, append([]byte("batch-data-"), make([]byte, 32<<10)...))
		})
	}
	ok, err := e.handleBlockingEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, e.protectedStepCh, 1)
	require.NotNil(t, e.pendingProtectedStep)
	rd := e.rawNode.Ready()
	require.Len(t, rd.Entries, 3)
	bytes := 0
	for _, entry := range rd.Entries {
		bytes += len(entry.GetData())
	}
	require.Less(t, bytes, protectedAppendBatchBytes)
}

func TestProtectedAppendBatchRejectsUncommittedControlPrefix(t *testing.T) {
	e, _, client := appendBatchFixture(t)
	enqueueBatchAppend(t, client, 2, func(m *raftpb.Message) { m.Entries[0].Data = encodeProposalEnvelope(2, []byte("uncommitted-control")) })
	ok, err := e.handleBlockingEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, e.drainReady())
	require.Equal(t, uint64(1), e.applied)
	enqueueBatchAppend(t, client, 3, nil)
	enqueueBatchAppend(t, client, 4, nil)
	ok, err = e.handleBlockingEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, e.protectedStepCh, 1, "uncommitted control cannot hide ahead of a data-only batch")
	require.Len(t, e.rawNode.Ready().Entries, 1)
}

func TestProtectedAppendBatchAcceptsUncommittedDataPrefix(t *testing.T) {
	e, _, client := appendBatchFixture(t)
	enqueueBatchAppend(t, client, 2, nil)
	ok, err := e.handleBlockingEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, e.drainReady())
	require.Equal(t, uint64(1), e.applied)
	for index := uint64(3); index <= 5; index++ {
		enqueueBatchAppend(t, client, index, nil)
	}
	ok, err = e.handleBlockingEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, e.protectedStepCh)
	require.Len(t, e.rawNode.Ready().Entries, 3, "a known data suffix must not defeat catch-up batching")
}

func TestProtectedAppendBatchBoundsExistingSuffix(t *testing.T) {
	for _, manyEntries := range []bool{false, true} {
		name := "bytes"
		if manyEntries {
			name = "entries"
		}
		t.Run(name, func(t *testing.T) {
			e, _, client := appendBatchFixture(t)
			last := uint64(2)
			enqueueBatchAppend(t, client, 2, func(m *raftpb.Message) {
				if !manyEntries {
					m.Entries[0].Data = encodeProposalEnvelope(2, append([]byte("batch-data-"), make([]byte, protectedAppendBatchBytes)...))
					return
				}
				for index := uint64(3); index <= protectedAppendBatchEntries+2; index++ {
					entry := proto.CloneOf(m.Entries[0])
					entry.Index = proto.Uint64(index)
					entry.Data = encodeProposalEnvelope(index, []byte("batch-data-value"))
					m.Entries = append(m.Entries, entry)
					last = index
				}
			})
			ok, err := e.handleBlockingEvent(nil)
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, e.drainReady())
			enqueueBatchAppend(t, client, last+1, nil)
			enqueueBatchAppend(t, client, last+2, nil)
			ok, err = e.handleBlockingEvent(nil)
			require.NoError(t, err)
			require.True(t, ok)
			require.Len(t, e.protectedStepCh, 1)
			require.Len(t, e.rawNode.Ready().Entries, 1)
		})
	}
}

func TestProtectedAppendBatchDetectsUnbufferedLocalWork(t *testing.T) {
	for _, kind := range []string{"read", "admin", "ticker"} {
		t.Run(kind, func(t *testing.T) {
			e, _, _ := appendBatchFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			input := queueProtectedBatchLocalInput(t, e, kind, ctx)
			require.Eventually(t, func() bool { return e.protectedAppendPriorityPending(input.tick) }, time.Second, time.Millisecond,
				"a ready unbuffered local input must stop batching")
		})
	}
}

type protectedBatchLocalInput struct {
	readDone  chan readResult
	adminDone chan adminResult
	tick      <-chan time.Time
}

func queueProtectedBatchLocalInput(t *testing.T, e *Engine, kind string, ctx context.Context) protectedBatchLocalInput {
	t.Helper()
	input := protectedBatchLocalInput{readDone: make(chan readResult, 1), adminDone: make(chan adminResult, 1)}
	switch kind {
	case "read":
		e.readCh = make(chan readRequest)
		go func() {
			select {
			case e.readCh <- readRequest{ctx: ctx, done: input.readDone}:
			case <-ctx.Done():
			}
		}()
	case "admin":
		e.adminCh = make(chan adminRequest)
		go func() {
			select {
			case e.adminCh <- adminRequest{ctx: ctx, done: input.adminDone}:
			case <-ctx.Done():
			}
		}()
	case "ticker":
		ticker := time.NewTicker(time.Millisecond)
		t.Cleanup(ticker.Stop)
		input.tick = ticker.C
	}
	return input
}

func TestProtectedAppendBatchServicesCapturedLocalWorkAfterReady(t *testing.T) {
	for _, kind := range []string{"read", "admin", "ticker"} {
		t.Run(kind, func(t *testing.T) { testProtectedAppendCapturedEvent(t, kind) })
	}
}

func testProtectedAppendCapturedEvent(t *testing.T, kind string) {
	t.Helper()
	e, _, client := appendBatchFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	input := queueProtectedBatchLocalInput(t, e, kind, ctx)
	require.Eventually(t, func() bool { return e.protectedAppendPriorityPending(input.tick) }, time.Second, time.Millisecond)
	require.NotNil(t, e.pendingProtectedBatchEvent)
	for index := uint64(2); index <= 4; index++ {
		enqueueBatchAppend(t, client, index, nil)
	}
	ok, err := e.handleBlockingEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, e.protectedStepCh, 2)
	require.Empty(t, input.readDone)
	require.Empty(t, input.adminDone)
	require.NoError(t, e.drainReady())
	cancel()
	guard, isRecording := e.nativeAdmission.(*recordingAdmission)
	require.True(t, isRecording)
	observations := len(guard.states)
	ok, err = e.handleEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Nil(t, e.pendingProtectedBatchEvent)
	switch kind {
	case "read":
		require.ErrorIs(t, (<-input.readDone).err, context.Canceled)
	case "admin":
		require.ErrorIs(t, (<-input.adminDone).err, context.Canceled)
	case "ticker":
		require.Len(t, guard.states, observations+2, "captured tick crosses the normal native scope exactly once")
	}
	require.Empty(t, e.pendingReads)
	require.NoError(t, e.drainReady())
	ok, err = e.handleEvent(nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, e.protectedStepCh)
	require.Len(t, e.rawNode.Ready().Entries, 2, "later normal work resumes without losing FIFO")
}

func TestProtectedAppendBatchFailsCapturedAPIWaiters(t *testing.T) {
	for _, admin := range []bool{false, true} {
		name := "read"
		if admin {
			name = "admin"
		}
		t.Run(name, func(t *testing.T) {
			e, _, _ := appendBatchFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			if admin {
				e.adminCh = make(chan adminRequest)
				go func() { _, err := e.submitAdminEx(ctx, adminRequest{action: adminActionAddVoter}); done <- err }()
			} else {
				e.readCh = make(chan readRequest)
				go func() { _, err := e.submitRead(ctx, true); done <- err }()
			}
			require.Eventually(t, func() bool { return e.protectedAppendPriorityPending(nil) }, time.Second, time.Millisecond)
			e.failPending(errClosed)
			select {
			case err := <-done:
				require.ErrorIs(t, err, errClosed)
			case <-time.After(time.Second):
				t.Fatal("captured API waiter was omitted from failure completion")
			}
			require.Nil(t, e.pendingProtectedBatchEvent)
		})
	}
}
