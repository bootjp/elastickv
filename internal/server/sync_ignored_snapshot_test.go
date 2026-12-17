package server

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

// The production sender streams Append entries. The snapshot header travels
// in its own chunk. By the final Recv the receiver has protected the index.
type ignoredSnapshotWire struct {
	enabled                                           atomic.Bool
	appendRelease, bodyEntered, bodyRelease, enqueued chan struct{}
	otherSnapshots                                    chan struct{}
}

type ignoredSnapshotStream struct {
	grpc.ServerStream
	wire     *ignoredSnapshotWire
	selected bool
}

const ignoredSnapshotHeader = "x-test-delayed-snapshot"

func (w *ignoredSnapshotWire) intercept(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	selected := false
	if w.enabled.Load() && info.FullMethod == pb.EtcdRaft_SendSnapshot_FullMethodName {
		selected = len(metadata.ValueFromIncomingContext(stream.Context(), ignoredSnapshotHeader)) != 0
		if !selected {
			// Compaction may independently schedule the same checkpoint. Hold
			// that RPC outside the transport's single receive slot.
			select {
			case <-w.otherSnapshots:
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
		}
	}
	return handler(srv, &ignoredSnapshotStream{ServerStream: stream, wire: w, selected: selected})
}

func (s *ignoredSnapshotStream) RecvMsg(msg any) error {
	if err := s.ServerStream.RecvMsg(msg); err != nil {
		return err
	}
	release, err := s.releaseFor(msg)
	if err != nil || release == nil {
		return err
	}
	select {
	case <-release:
		return nil
	case <-s.Context().Done():
		return s.Context().Err()
	}
}

func (s *ignoredSnapshotStream) releaseFor(msg any) (<-chan struct{}, error) {
	w := s.wire
	if !w.enabled.Load() {
		return nil, nil
	}
	switch payload := msg.(type) {
	case *pb.EtcdRaftMessage:
		var m raftpb.Message
		if err := proto.Unmarshal(payload.Message, &m); err != nil {
			return nil, err
		}
		if m.GetType() == raftpb.MsgApp && len(m.Entries) != 0 {
			return w.appendRelease, nil
		}
	case *pb.EtcdRaftSnapshotChunk:
		if s.selected && payload.Final {
			close(w.bodyEntered)
			return w.bodyRelease, nil
		}
	}
	return nil, nil
}

func (s *ignoredSnapshotStream) SendMsg(msg any) error {
	if s.selected {
		// SendAndClose is reached only after finalize and protected enqueue.
		close(s.wire.enqueued)
	}
	return s.ServerStream.SendMsg(msg)
}

func TestSyncIgnoredSnapshotPublicAdmission(t *testing.T) {
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	base := t.TempDir()
	ids := multiEnablementIdentities(t, base)
	initial := startVersionCASStressCluster(t, base, ids)
	// The activation worker must publish its certificate before shutdown.
	leader := multiEnablementLeader(t, initial)
	activeIndex := leader.runtime.Engine.Status().AppliedIndex
	require.Eventually(t, func() bool {
		return leader.runtime.Engine.Status().LastSnapshotIndex >= activeIndex
	}, bootstrapE2EWaitTimeout, 10*time.Millisecond)
	multiEnablementStop(t, initial)
	// Keep the leader's log available for Append while the receiver holds
	// the snapshot RPC. Only the third voter checkpoints every entry.
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "100000")
	wires := make([]ignoredSnapshotWire, len(ids))
	for i := range ids {
		ids[i].protectedStreamInterceptor = wires[i].intercept
	}
	// Elect the leader from the two log-retaining voters before starting
	// the checkpoint voter with its own snapshot count.
	const ci = 2
	members := multiEnablementStart(t, base, ids[:ci], true)
	a := multiEnablementLeader(t, members)
	var ai int
	for i, member := range members {
		if member == a {
			ai = i
		}
	}
	bi := 1 - ai
	cfg, err := a.runtime.Engine.Configuration(t.Context())
	require.NoError(t, err)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	members = append(members, multiEnablementStartMember(t, base, ids[ci], cfg.Servers, true))
	defer multiEnablementStop(t, members)
	require.Eventually(t, members[ci].runtime.PublicReady, bootstrapE2EWaitTimeout, time.Millisecond)
	wire := &wires[bi]
	wire.appendRelease, wire.bodyEntered, wire.bodyRelease = make(chan struct{}), make(chan struct{}), make(chan struct{})
	wire.enqueued, wire.otherSnapshots = make(chan struct{}), make(chan struct{})
	defer close(wire.otherSnapshots)
	b := members[bi]
	require.Eventually(t, b.runtime.PublicReady, bootstrapE2EWaitTimeout, time.Millisecond)
	start := b.runtime.Engine.Status()
	require.Equal(t, raftengine.StateFollower, start.State)
	require.Equal(t, ids[ai].id, start.Leader.ID)
	ctx, cancel := context.WithTimeout(t.Context(), bootstrapE2EWaitTimeout)
	defer cancel()
	const key = "delayed-snapshot-key"
	put := func(value string) uint64 {
		t.Helper()
		result, err := a.coordinate.Dispatch(ctx, &kv.OperationGroup[kv.OP]{Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: []byte(key), Value: []byte(value)}}})
		require.NoError(t, err)
		require.Positive(t, result.CommitIndex)
		return result.CommitIndex
	}
	releaseAppend := sync.OnceFunc(func() { close(wire.appendRelease) })
	releaseBody := sync.OnceFunc(func() { close(wire.bodyRelease) })
	defer releaseAppend()
	defer releaseBody()
	wire.enabled.Store(true)
	cut := put("checkpoint")
	require.Eventually(t, func() bool { return members[ci].runtime.Engine.Status().LastSnapshotIndex >= cut }, bootstrapE2EWaitTimeout, time.Millisecond)
	source, exists, err := etcd.OpenPersistedSnapshotExport(ids[ci].dir)
	require.NoError(t, err)
	require.True(t, exists)
	defer func() { require.NoError(t, source.Close()) }()
	meta := source.Metadata()
	require.GreaterOrEqual(t, meta.Index, cut)
	require.Less(t, b.runtime.Engine.Status().AppliedIndex, meta.Index)
	var body bytes.Buffer
	_, err = source.WriteTo(&body)
	require.NoError(t, err)
	require.NotEmpty(t, body.Bytes())

	// A separate transfer of the third voter's WAL-valid checkpoint allows
	// native Append to progress independently of the slow snapshot stream.
	remote := ids[bi].config.Local
	transport := etcd.NewGRPCTransport([]etcd.Peer{{ID: ids[bi].id, NodeID: remote.Member, Address: remote.Address}})
	defer func() { require.NoError(t, transport.Close()) }()
	require.NoError(t, transport.ConfigurePeerSessions(a.domain.Owners[1], 1, ids[ai].config.ClientTLS, map[uint64]peersession.Node{remote.Member: remote}))
	sent := make(chan error, 1)
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		sent <- transport.Dispatch(metadata.AppendToOutgoingContext(ctx, ignoredSnapshotHeader, "1"), raftpb.Message{
			Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(ids[ai].config.Local.Member), To: proto.Uint64(remote.Member),
			Term: proto.Uint64(start.Term), Snapshot: &raftpb.Snapshot{Data: body.Bytes(), Metadata: &raftpb.SnapshotMetadata{
				Index: proto.Uint64(meta.Index), Term: proto.Uint64(meta.Term), ConfState: meta.ConfState}},
		})
	}()
	defer func() {
		cancel()
		releaseAppend()
		releaseBody()
		<-joined
	}()
	select {
	case <-wire.bodyEntered:
	case err := <-sent:
		t.Fatalf("snapshot ended before the protected body read: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.Less(t, b.runtime.Engine.Status().AppliedIndex, meta.Index)
	releaseAppend()
	// Verify that B catches up by Append with the snapshot body still blocked.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		s := b.runtime.Engine.Status()
		require.GreaterOrEqual(c, s.AppliedIndex, meta.Index, "follower: %+v leader: %+v", s, a.runtime.Engine.Status())
	}, bootstrapE2EWaitTimeout, 10*time.Millisecond)
	put("past checkpoint")
	multiEnablementReplicatedRead(t, b, key, "past checkpoint")
	require.Eventually(t, func() bool {
		s := b.runtime.Engine.Status()
		return s.AppliedIndex > meta.Index && s.CommitIndex >= s.AppliedIndex
	}, bootstrapE2EWaitTimeout, time.Millisecond)
	before, err := b.domain.Admission.Ticket(1)
	require.NoError(t, err)
	require.True(t, b.runtime.PublicReady())
	owned, op, err := b.domain.Admission.Begin(ctx, raftadmission.Data)
	require.NoError(t, err)
	defer op.CancelAndJoin()
	releaseBody()
	testutil.Closed(t, wire.enqueued, bootstrapE2EWaitTimeout, "receiver did not enqueue the snapshot")
	streamErr := testutil.Recv(t, sent, bootstrapE2EWaitTimeout, "snapshot RPC")
	// An enqueued token pins this file until the owner handles it. B has
	// no local checkpoint at S. Establish completion without a rescue write.
	require.Less(t, b.runtime.Engine.Status().LastSnapshotIndex, meta.Index)
	path := filepath.Join(ids[bi].dir, "fsm-snap", fmt.Sprintf("%016x.fsm", meta.Index))
	require.Eventually(t, func() bool { _, err := os.Stat(path); return os.IsNotExist(err) }, bootstrapE2EWaitTimeout, time.Millisecond)
	callerErr := owned.Err()
	op.CancelAndJoin()
	require.Eventually(t, b.runtime.PublicReady, bootstrapE2EWaitTimeout, time.Millisecond)
	conns := clusterbootstrap.NewBootstrapRuntimeConnCache([]*clusterbootstrap.GroupRuntime{a.runtime})
	defer func() { require.NoError(t, conns.Close()) }()
	conn, err := conns.ConnFor(remote.Address)
	require.NoError(t, err)
	value, err := pb.NewTransactionalKVClient(conn).Get(ctx, &pb.GetRequest{Key: []byte(key), NeedCommitTs: true})
	require.NoError(t, err)
	require.Equal(t, "past checkpoint", string(value.GetValue()))
	require.Positive(t, value.GetCommitTs())
	end := b.runtime.Engine.Status()
	require.Equal(t, start.State, end.State)
	require.Equal(t, start.Term, end.Term)
	require.Equal(t, start.Leader, end.Leader)
	require.Equal(t, start.ConfigurationIndex, end.ConfigurationIndex)
	after, err := b.domain.Admission.Ticket(1)
	require.NoError(t, err)
	t.Logf("public follower Get succeeded after covered snapshot S=%d, applied=%d, term=%d, configuration=%d", meta.Index, end.AppliedIndex, end.Term, end.ConfigurationIndex)
	require.True(t, before == after, "covered snapshot retired the follower's admission generation (caller=%v, snapshot RPC=%v)", callerErr, streamErr)
	require.NoError(t, callerErr)
	require.NoError(t, streamErr)
}
