package etcd

import (
	"context"
	"math"
	"net"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func proposeDispatchEntry(t *testing.T, leader *Engine) uint64 {
	t.Helper()
	last, err := leader.storage.LastIndex()
	require.NoError(t, err)
	require.NoError(t, leader.rawNode.Propose(encodeProposalEnvelope(leader.nextID(), []byte("entry"))))
	require.NoError(t, leader.drainReady())
	return last + 1
}

func TestDispatchAcknowledgedAppendDropPreservesPipeline(t *testing.T) {
	leader, slow, healthy := newDispatchRecoveryCluster(t)
	q := leader.peerDispatchers[slow.nodeID]
	require.Empty(t, q.normal)
	normal := q.normal
	q.normal = make(chan dispatchRequest, 1)
	proposeDispatchEntry(t, leader)
	require.Len(t, q.normal, 1)
	lost := proposeDispatchEntry(t, leader)
	require.Equal(t, uint64(1), leader.DispatchDropCount())
	require.Len(t, leader.dispatchReportCh, 1)
	report := <-leader.dispatchReportCh
	normal <- <-q.normal
	q.normal = normal
	drainDispatchLink(t, leader, healthy)
	for range defaultHeartbeatTick {
		leader.rawNode.Tick()
	}
	drainDispatchLink(t, leader, slow)
	require.Equal(t, lost, slow.applied)
	suffix := proposeDispatchEntry(t, leader)
	verifyAcknowledgedDispatchReport(t, leader, slow, report, suffix)
}

func TestDispatchAcknowledgedAppendRPCFailurePreservesPipeline(t *testing.T) {
	leader, slow, _ := newDispatchRecoveryCluster(t)
	received := make(chan raftpb.Message, 1)
	release := make(chan struct{})
	receiver := &GRPCTransport{}
	receiver.SetHandler(func(ctx context.Context, msg raftpb.Message) error {
		received <- msg
		select {
		case <-release:
			return status.Error(codes.ResourceExhausted, "delayed failure")
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	listener := bufconn.Listen(1 << 16)
	server := grpc.NewServer()
	receiver.Register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	conn, err := grpc.NewClient("passthrough:///peer", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	peer := leader.peers[slow.nodeID]
	leader.transport.peers[slow.nodeID] = peer
	leader.transport.clients[peer.Address] = pb.NewEtcdRaftClient(conn)
	leader.transport.SetSendStreamEnabled(false)

	index := proposeDispatchEntry(t, leader)
	q := leader.peerDispatchers[slow.nodeID]
	require.Len(t, q.normal, 1)
	req := <-q.normal
	done := make(chan struct{})
	go func() {
		leader.handleDispatchRequest(t.Context(), req)
		close(done)
	}()
	msg := testutil.Recv(t, received, testDispatchReportTimeout, "Append RPC did not reach the receiver")
	require.Equal(t, raftpb.MsgApp, msg.GetType())
	require.NoError(t, slow.rawNode.Step(&msg))
	drainDispatchLink(t, leader, slow)
	require.Equal(t, index, slow.applied)
	suffix := proposeDispatchEntry(t, leader)
	close(release)
	testutil.Closed(t, done, testDispatchReportTimeout, "Append RPC did not complete")
	require.Equal(t, map[string]uint64{codes.ResourceExhausted.String(): 1}, leader.DispatchErrorCountsByCode())
	require.Len(t, leader.dispatchReportCh, 1)
	verifyAcknowledgedDispatchReport(t, leader, slow, <-leader.dispatchReportCh, suffix)
}

func verifyAcknowledgedDispatchReport(t *testing.T, leader, slow *Engine, report dispatchReport, suffix uint64) {
	t.Helper()
	q := leader.peerDispatchers[slow.nodeID]
	before := leader.rawNode.Status().Progress[slow.nodeID]
	require.Equal(t, tracker.StateReplicate, before.State)
	require.Equal(t, suffix-1, before.Match)
	require.Equal(t, suffix+1, before.Next)
	require.Equal(t, 1, before.Inflights.Count())
	queued := queuedDispatchMessages(q.normal)
	leader.handleDispatchReport(report)
	after := leader.rawNode.Status().Progress[slow.nodeID]
	require.Equal(t, queued, queuedDispatchMessages(q.normal))

	// Deliver a real heartbeat and response ahead of the outstanding suffix.
	// A reset to Probe permits another copy of the suffix to enter the FIFO.
	for range defaultHeartbeatTick {
		leader.rawNode.Tick()
	}
	require.NoError(t, leader.drainReady())
	require.Len(t, q.heartbeat, 1)
	hb := <-q.heartbeat
	require.NoError(t, slow.rawNode.Step(&hb.msg))
	require.NoError(t, hb.Close())
	require.NoError(t, slow.drainReady())
	replies := slow.peerDispatchers[leader.nodeID].heartbeat
	require.Len(t, replies, 1)
	reply := <-replies
	require.Equal(t, raftpb.MsgHeartbeatResp, reply.msg.GetType())
	require.NoError(t, leader.rawNode.Step(&reply.msg))
	require.NoError(t, reply.Close())
	require.NoError(t, leader.drainReady())
	afterHeartbeat := queuedDispatchMessages(q.normal)
	var indexes []uint64
	for _, msg := range afterHeartbeat {
		for _, entry := range msg.Entries {
			indexes = append(indexes, entry.GetIndex())
		}
	}
	t.Logf("Match %d, %s -> %s, Next %d -> %d, inflights %d -> %d, queued data %v",
		before.Match, before.State, after.State, before.Next, after.Next, before.Inflights.Count(), after.Inflights.Count(), indexes)
	require.Equal(t, []uint64{suffix}, indexes)
	require.Equal(t, before, after)
	// The heartbeat response also prompts an empty Append behind the suffix.
	require.Len(t, afterHeartbeat, len(queued)+1)
	require.Equal(t, queued, afterHeartbeat[:len(queued)])
	require.Equal(t, raftpb.MsgApp, afterHeartbeat[len(queued)].GetType())
	require.Empty(t, afterHeartbeat[len(queued)].Entries)
	drainDispatchLink(t, leader, slow)
	require.Equal(t, suffix, slow.applied)
}

func TestDispatchLostAppendRecovery(t *testing.T) {
	for _, feedback := range []string{"data", "legacy", "empty", "full report queue"} {
		t.Run(feedback, func(t *testing.T) {
			leader, slow, healthy := newDispatchRecoveryCluster(t)
			term := leader.rawNode.BasicStatus().GetTerm()
			index := proposeDispatchEntry(t, leader)
			q := leader.peerDispatchers[slow.nodeID]
			require.Len(t, q.normal, 1)
			lost := <-q.normal
			require.Len(t, lost.msg.Entries, 1)
			require.Equal(t, index, lost.msg.Entries[0].GetIndex())
			require.Less(t, leader.rawNode.Status().Progress[slow.nodeID].Match, index)
			drainDispatchLink(t, leader, healthy)
			filler := dispatchReport{to: healthy.nodeID, msgType: raftpb.MsgHeartbeat}
			switch feedback {
			case "legacy":
				leader.postDispatchReport(dispatchReport{to: slow.nodeID, msgType: raftpb.MsgApp})
			case "empty":
				commitOnly := lost.msg
				commitOnly.Entries = nil
				commitOnly.Commit = uint64Ptr(index)
				leader.reportFailedDispatch(commitOnly)
			case "full report queue":
				leader.dispatchReportCh = make(chan dispatchReport, 1)
				leader.dispatchReportCh <- filler
				leader.reportFailedDispatch(lost.msg)
			case "data":
				leader.reportFailedDispatch(lost.msg)
			}
			require.NoError(t, lost.Close())
			require.Len(t, leader.dispatchReportCh, 1)
			report := <-leader.dispatchReportCh
			if feedback == "full report queue" {
				require.Equal(t, filler, report)
			} else {
				leader.handleDispatchReport(report)
				require.Equal(t, tracker.StateProbe, leader.rawNode.Status().Progress[slow.nodeID].State)
			}
			for range defaultHeartbeatTick {
				leader.rawNode.Tick()
			}
			drainDispatchLink(t, leader, slow)
			progress := leader.rawNode.Status().Progress[slow.nodeID]
			require.Equal(t, tracker.StateReplicate, progress.State)
			require.Equal(t, index, progress.Match)
			require.Equal(t, index, slow.applied)
			require.Equal(t, term, leader.rawNode.BasicStatus().GetTerm())
		})
	}
}

func TestDispatchLostAppendRecoveryAfterPartialAck(t *testing.T) {
	leader, follower, healthy := newDispatchRecoveryCluster(t)
	term := leader.rawNode.BasicStatus().GetTerm()
	q := leader.peerDispatchers[follower.nodeID].normal
	first := proposeDispatchEntry(t, leader)
	require.Len(t, q, 1)
	delayed := <-q
	leader.rawNode.ReportUnreachable(follower.nodeID)
	last := proposeDispatchEntry(t, leader)
	require.Len(t, q, 1)
	lost := <-q
	require.Len(t, lost.msg.Entries, 2)
	require.Equal(t, first, lost.msg.Entries[0].GetIndex())
	require.Equal(t, last, lost.msg.Entries[1].GetIndex())
	leader.reportFailedDispatch(lost.msg)
	require.NoError(t, lost.Close())
	require.Len(t, leader.dispatchReportCh, 1)
	report := <-leader.dispatchReportCh
	require.Equal(t, last, report.appendLast)

	// Only the original single-entry Append reaches the follower.
	require.NoError(t, follower.rawNode.Step(&delayed.msg))
	require.NoError(t, delayed.Close())
	require.NoError(t, follower.drainReady())
	replies := follower.peerDispatchers[leader.nodeID].normal
	require.Len(t, replies, 1)
	ack := <-replies
	require.Equal(t, raftpb.MsgAppResp, ack.msg.GetType())
	require.NoError(t, leader.rawNode.Step(&ack.msg))
	require.NoError(t, ack.Close())
	require.NoError(t, leader.drainReady())
	pr := leader.rawNode.Status().Progress[follower.nodeID]
	require.Equal(t, tracker.StateReplicate, pr.State)
	require.Equal(t, first, pr.Match)
	require.Greater(t, pr.Next, last)
	discardDispatchAppends(t, q, last)
	leader.handleDispatchReport(report)
	require.Equal(t, tracker.StateProbe, leader.rawNode.Status().Progress[follower.nodeID].State)
	drainDispatchLink(t, leader, healthy)
	for range defaultHeartbeatTick {
		leader.rawNode.Tick()
	}
	drainDispatchLink(t, leader, follower)
	require.Equal(t, last, leader.rawNode.Status().Progress[follower.nodeID].Match)
	require.Equal(t, last, follower.applied)
	require.Equal(t, term, leader.rawNode.BasicStatus().GetTerm())
}

// Hold a failure report while the real follower receives and acknowledges the
// entire Append. Callers change exactly one condition before owner delivery.
func holdAcknowledgedDispatchReport(t *testing.T, leader, follower *Engine) dispatchReport {
	t.Helper()
	index := proposeDispatchEntry(t, leader)
	messages := queuedDispatchMessages(leader.peerDispatchers[follower.nodeID].normal)
	require.Len(t, messages, 1)
	leader.reportFailedDispatch(messages[0])
	require.Len(t, leader.dispatchReportCh, 1)
	report := <-leader.dispatchReportCh
	require.Equal(t, index, report.appendLast)
	require.Equal(t, leader.rawNode.BasicStatus().GetTerm(), report.appendTerm)
	drainDispatchLink(t, leader, follower)
	require.Equal(t, index, leader.rawNode.Status().Progress[follower.nodeID].Match)
	return report
}

func TestDispatchAppendReportAfterTermChange(t *testing.T) {
	leader, follower, _ := newDispatchRecoveryCluster(t)
	report := holdAcknowledgedDispatchReport(t, leader, follower)
	leader.rawNode.TransferLeader(follower.nodeID)
	drainDispatchLink(t, leader, follower)
	require.Equal(t, follower.nodeID, follower.rawNode.BasicStatus().Lead)
	follower.rawNode.TransferLeader(leader.nodeID)
	drainDispatchLink(t, follower, leader)
	status := leader.rawNode.Status()
	require.Equal(t, leader.nodeID, status.Lead)
	require.Greater(t, status.GetTerm(), report.appendTerm)
	require.Greater(t, status.Progress[follower.nodeID].Match, report.appendLast)
	require.Equal(t, tracker.StateReplicate, status.Progress[follower.nodeID].State)
	leader.handleDispatchReport(report)
	require.Equal(t, tracker.StateProbe, leader.rawNode.Status().Progress[follower.nodeID].State)
}

func TestDispatchAppendReportAfterLaterAck(t *testing.T) {
	leader, follower, _ := newDispatchRecoveryCluster(t)
	report := holdAcknowledgedDispatchReport(t, leader, follower)
	later := proposeDispatchEntry(t, leader)
	drainDispatchLink(t, leader, follower)
	require.Greater(t, later, report.appendLast)
	require.Equal(t, later, leader.rawNode.Status().Progress[follower.nodeID].Match)
	suffix := proposeDispatchEntry(t, leader)
	require.Equal(t, report.appendTerm, leader.rawNode.BasicStatus().GetTerm())
	verifyAcknowledgedDispatchReport(t, leader, follower, report, suffix)
}

func TestDispatchAppendReportAfterMembershipReplacement(t *testing.T) {
	leader, old, _ := newDispatchRecoveryCluster(t)
	report := holdAcknowledgedDispatchReport(t, leader, old)
	id := old.nodeID
	leader.rawNode.ApplyConfChange(&raftpb.ConfChange{Type: raftpb.ConfChangeRemoveNode.Enum(), NodeId: &id})
	require.NotContains(t, leader.rawNode.Status().Progress, id)
	require.False(t, leader.acknowledgedDispatchAppend(report))
	leader.rawNode.ApplyConfChange(&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: &id})
	require.Zero(t, leader.rawNode.Status().Progress[id].Match)
	require.False(t, leader.acknowledgedDispatchAppend(report))
	leader.handleDispatchReport(report)
	replacement := identityElectionEngine(t, id)
	replacement.raftCutoverIndex = orInertCutover(nil)
	for range defaultHeartbeatTick {
		leader.rawNode.Tick()
	}
	drainDispatchLink(t, leader, replacement)
	require.Equal(t, report.appendLast, replacement.applied)
	require.Equal(t, report.appendTerm, leader.rawNode.BasicStatus().GetTerm())
	suffix := proposeDispatchEntry(t, leader)
	verifyAcknowledgedDispatchReport(t, leader, replacement, report, suffix)
}

func TestDispatchAppendReportUnknownRange(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*raftpb.Message)
	}{
		{"missing term", func(m *raftpb.Message) { m.Term = nil }},
		{"unscoped sender", func(m *raftpb.Message) { m.From = nil }},
		{"foreign sender", func(m *raftpb.Message) { m.From = uint64Ptr(3) }},
		{"commit only", func(m *raftpb.Message) { m.Entries = nil }},
		{"missing predecessor", func(m *raftpb.Message) { m.Index = nil }},
		{"missing predecessor term", func(m *raftpb.Message) { m.LogTerm = nil }},
		{"zero predecessor term", func(m *raftpb.Message) { m.LogTerm = uint64Ptr(0) }},
		{"missing entry term", func(m *raftpb.Message) { m.Entries[0].Term = nil }},
		{"zero entry term", func(m *raftpb.Message) { m.Entries[0].Term = uint64Ptr(0) }},
		{"future entry term", func(m *raftpb.Message) { m.Entries[0].Term = uint64Ptr(m.GetTerm() + 1) }},
		{"older than predecessor", func(m *raftpb.Message) { m.Entries[0].Term = uint64Ptr(m.GetLogTerm() - 1) }},
		{"decreasing terms", func(m *raftpb.Message) {
			m.Entries = append(m.Entries, &raftpb.Entry{Index: uint64Ptr(m.Entries[0].GetIndex() + 1), Term: uint64Ptr(1)})
		}},
		{"index overflow", func(m *raftpb.Message) {
			m.Index, m.Entries[0].Index = uint64Ptr(math.MaxUint64), uint64Ptr(0)
		}},
		{"snapshot side payload", func(m *raftpb.Message) { m.Snapshot = &raftpb.Snapshot{} }},
		{"missing last index", func(m *raftpb.Message) { m.Entries[0].Index = nil }},
		{"gap", func(m *raftpb.Message) { m.Index = uint64Ptr(0) }},
		{"nil entry", func(m *raftpb.Message) { m.Entries[0] = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leader, follower, _ := newDispatchRecoveryCluster(t)
			index := proposeDispatchEntry(t, leader)
			messages := queuedDispatchMessages(leader.peerDispatchers[follower.nodeID].normal)
			require.Len(t, messages, 1)
			tc.change(&messages[0])
			leader.reportFailedDispatch(messages[0])
			drainDispatchLink(t, leader, follower)
			pr := leader.rawNode.Status().Progress[follower.nodeID]
			require.Equal(t, index, pr.Match)
			require.Equal(t, tracker.StateReplicate, pr.State)
			require.Len(t, leader.dispatchReportCh, 1)
			report := <-leader.dispatchReportCh
			require.Zero(t, report.appendTerm)
			require.Zero(t, report.appendLast)
			leader.handleDispatchReport(report)
			require.Equal(t, tracker.StateProbe, leader.rawNode.Status().Progress[follower.nodeID].State)
		})
	}
}

func TestDispatchAppendReportConstruction(t *testing.T) {
	e := &Engine{nodeID: 1}
	msg := raftpb.Message{Type: raftpb.MsgApp.Enum(), From: uint64Ptr(1), To: uint64Ptr(2),
		Index: uint64Ptr(0), LogTerm: uint64Ptr(0), Term: uint64Ptr(4),
		Entries: []*raftpb.Entry{
			{Index: uint64Ptr(1), Term: uint64Ptr(1)},
			{Index: uint64Ptr(2), Term: uint64Ptr(2)},
			{Index: uint64Ptr(3), Term: uint64Ptr(2)},
		}}
	require.Equal(t, dispatchReport{to: 2, msgType: raftpb.MsgApp, appendTerm: 4, appendLast: 3}, e.failedDispatchReport(msg))
	for _, to := range []uint64{0, e.nodeID} {
		msg.To = &to
		require.Equal(t, dispatchReport{to: to, msgType: raftpb.MsgApp}, e.failedDispatchReport(msg))
	}
}

func dispatchReportArbiter(t *testing.T, leader *Engine) *raftadmission.Arbiter {
	t.Helper()
	a, err := raftadmission.New(raftadmission.Config{Cluster: raftbootstrap.UUID{1}, DefaultGroup: 1, Groups: []uint64{1},
		ValidatePayload: func(raftadmission.Kind, uint64, []byte) error { return raftadmission.ErrClosed }})
	require.NoError(t, err)
	t.Cleanup(a.Close)
	leader.groupID, leader.nativeAdmission, leader.nativeConfigurationIndex = 1, a, leader.currentConfigIndex()
	require.NoError(t, leader.withNative(t.Context(), nil, func() error { return nil }))
	return a
}

func TestDispatchAppendReportLocalOwnerDenial(t *testing.T) {
	for _, tc := range []struct {
		name                string
		covered, unassigned bool
	}{
		{"shutdown/covered", true, false}, {"shutdown/outstanding", false, false},
		{"unassigned group/covered", true, true}, {"unassigned group/outstanding", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leader, follower, _ := newDispatchRecoveryCluster(t)
			dispatchReportArbiter(t, leader)
			leader.closeCh = make(chan struct{})
			report := holdAcknowledgedDispatchReport(t, leader, follower)
			index := proposeDispatchEntry(t, leader)
			q := leader.peerDispatchers[follower.nodeID].normal
			queued := queuedDispatchMessages(q)
			if !tc.covered {
				require.Len(t, queued, 1)
				report = leader.failedDispatchReport(queued[0])
				require.Equal(t, index, report.appendLast)
			}
			require.Equal(t, tc.covered, leader.acknowledgedDispatchAppend(report))
			before := leader.rawNode.Status().Progress[follower.nodeID]
			require.Equal(t, tracker.StateReplicate, before.State)
			leader.dispatchReportCh <- report
			if tc.unassigned {
				// WithNative itself refuses an unregistered local group.
				leader.groupID = 2
			} else {
				leader.requestShutdown()
				running, err := leader.handleEvent(nil)
				require.NoError(t, err)
				require.False(t, running)
				require.Len(t, leader.dispatchReportCh, 1)
			}
			// Deliver as though the select had already dequeued the report.
			leader.handleDispatchReport(<-leader.dispatchReportCh)
			if tc.unassigned {
				require.ErrorIs(t, leader.Err(), raftengine.ErrNativeAdmissionDenied)
				require.ErrorIs(t, leader.Err(), raftadmission.ErrClosed)
				require.Equal(t, raftengine.StateShutdown, leader.State())
			}
			require.Equal(t, before, leader.rawNode.Status().Progress[follower.nodeID])
			require.Equal(t, queued, queuedDispatchMessages(q))
		})
	}
}

// Capture the follower's actual response at protected ingress while holding
// the local failed-send report for the same Append on the leader.
func queuedDispatchAck(t *testing.T, leader, follower *Engine, client pb.EtcdRaftClient) (dispatchReport, protectedStep) {
	t.Helper()
	index := proposeDispatchEntry(t, leader)
	q := leader.peerDispatchers[follower.nodeID].normal
	require.Len(t, q, 1)
	appendReq := <-q
	leader.reportFailedDispatch(appendReq.msg)
	require.NoError(t, follower.rawNode.Step(&appendReq.msg))
	require.NoError(t, appendReq.Close())
	require.NoError(t, follower.drainReady())
	replies := follower.peerDispatchers[leader.nodeID].normal
	require.Len(t, replies, 1)
	reply := <-replies
	require.Equal(t, raftpb.MsgAppResp, reply.msg.GetType())
	require.Equal(t, index, reply.msg.GetIndex())
	wire, err := proto.Marshal(&reply.msg)
	require.NoError(t, err)
	require.NoError(t, reply.Close())
	_, err = client.Send(t.Context(), &pb.EtcdRaftMessage{Message: wire})
	require.NoError(t, err)
	in := protectedTestQueue(leader, raftpb.MsgAppResp)
	require.Len(t, in, 1)
	require.Len(t, leader.dispatchReportCh, 1)
	return <-leader.dispatchReportCh, <-in
}

func TestDispatchAppendReportProtectedAck(t *testing.T) {
	for _, mode := range []string{"live", "receipt revoked", "generation suspended", "numeric ID reinstalled"} {
		t.Run(mode, func(t *testing.T) {
			leader, owner, client := protectedQueueFixture(t)
			follower := identityElectionEngine(t, 2)
			leader.raftCutoverIndex, follower.raftCutoverIndex = orInertCutover(nil), orInertCutover(nil)
			leader.dispatchReportCh = make(chan dispatchReport, 1)
			require.NoError(t, leader.rawNode.Campaign())
			drainDispatchLink(t, leader, follower)

			a := dispatchReportArbiter(t, leader)
			publishRecoveryReadProjection(t, &transportTestNode{engine: leader}, &recoveryReadTestAdmission{Arbiter: a}, 1, false)
			leader.admissionChanged = func() { owner.SuspendGroup(leader.groupID) }
			report, ack := queuedDispatchAck(t, leader, follower, client)
			require.NoError(t, ack.receipt.Check(t.Context()))
			require.Equal(t, report.appendTerm, ack.message.GetTerm())
			require.Equal(t, report.appendLast, ack.message.GetIndex())
			require.ErrorIs(t, leader.handleTransportMessage(t.Context(), ack.message), peersession.ErrDenied)
			switch mode {
			case "receipt revoked":
				owner.SuspendGroup(leader.groupID)
				require.Equal(t, codes.PermissionDenied, status.Code(ack.receipt.Check(t.Context())))
			case "generation suspended":
				a.Suspend(leader.groupID)
				require.NoError(t, ack.receipt.Check(t.Context()))
			case "numeric ID reinstalled":
				// Stress the owner boundary even if the native configuration is
				// forced through ID reuse, which protected policy forbids.
				projection, ok := owner.GroupProjection(leader.groupID)
				require.True(t, ok)
				// The production protected apply path stops before removing
				// the member, and invalidates the queued receipt at this point.
				remove := raftpb.ConfChange{Type: raftpb.ConfChangeRemoveNode.Enum(), NodeId: &follower.nodeID}
				_, err := leader.transitionConfChange(leader.nativeConfigurationIndex+1, remove)
				require.ErrorContains(t, err, "protected configuration change requires exact policy context")
				require.Contains(t, leader.rawNode.Status().Progress, follower.nodeID)
				require.Equal(t, codes.PermissionDenied, status.Code(ack.receipt.Check(t.Context())))
				for _, kind := range []raftpb.ConfChangeType{raftpb.ConfChangeRemoveNode, raftpb.ConfChangeAddNode} {
					_, err := leader.applyNativeConfChange(&raftpb.ConfChange{Type: kind.Enum(), NodeId: &follower.nodeID}, leader.nativeConfigurationIndex+1)
					require.NoError(t, err)
				}
				leader.configIndex.Store(leader.nativeConfigurationIndex)
				leader.refreshStatus()
				projection.Generation++
				projection.Configuration.Index = leader.nativeConfigurationIndex
				require.NoError(t, owner.UpdateGroup(projection))
				publishRecoveryReadProjection(t, &transportTestNode{engine: leader}, &recoveryReadTestAdmission{Arbiter: a}, projection.Generation, false)
				require.Zero(t, leader.rawNode.Status().Progress[follower.nodeID].Match)
				require.Equal(t, codes.PermissionDenied, status.Code(ack.receipt.Check(t.Context())))
			}
			before := leader.rawNode.Status().Progress[follower.nodeID]
			require.Less(t, before.Match, report.appendLast)
			require.Equal(t, mode == "live", leader.handleProtectedStep(ack))
			after := leader.rawNode.Status().Progress[follower.nodeID]
			if mode == "live" {
				require.Equal(t, report.appendLast, after.Match)
				leader.handleDispatchReport(report)
				require.Equal(t, after, leader.rawNode.Status().Progress[follower.nodeID])
				return
			}
			require.Equal(t, before, after)
			leader.handleDispatchReport(report)
			pr := leader.rawNode.Status().Progress[follower.nodeID]
			require.Equal(t, before.Match, pr.Match)
			require.Equal(t, tracker.StateProbe, pr.State)
		})
	}
}
