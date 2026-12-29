package etcd

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestWALPendingPromotionRestartBeforeLearnerAddCommits(t *testing.T) {
	for _, tc := range []struct {
		name       string
		change     func(*walVerifiedRoute)
		wantReject bool
		split      bool
	}{
		{name: "matching entries"},
		{name: "separate commits", split: true},
		{name: "different learner add", change: func(r *walVerifiedRoute) { r.LearnerAdd.Digest[0] ^= 1 }, wantReject: true},
		{name: "different promotion", change: func(r *walVerifiedRoute) { r.Promotion.Digest[0] ^= 1 }, wantReject: true},
		{name: "different participation", change: func(r *walVerifiedRoute) { r.Participation[0] ^= 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMVCCPromotionTestFixture(t)
			dir := t.TempDir()
			route := seedWALPendingPromotionBeforeLearnerAdd(t, dir, f, tc.change)
			address := route.Address
			if tc.change != nil {
				address = ""
			}
			t.Run("commit", func(t *testing.T) {
				commitWALPendingPromotion(t, dir, f, route, !tc.wantReject, tc.split, address)
			})
			t.Run("restart-after-commit", func(t *testing.T) {
				e := openWALPromotionReceiver(t, dir, f)
				require.True(t, mvccPeerCanVote(e.mvccPeerConf.Load(), 3))
				require.Equal(t, address, e.transport.verifiedRoute(3).peer.Address)
			})
		})
	}
}

func seedWALPendingPromotionBeforeLearnerAdd(t *testing.T, dir string, f mvccPromotionTestFixture,
	change func(*walVerifiedRoute),
) walVerifiedRoute {
	t.Helper()
	const base, term = snapshotCrashIndex, 4
	peers := []Peer{
		{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
		{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageVoter},
	}
	learner := Peer{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003", Suffrage: SuffrageLearner}
	ctx, err := encodeConfChangeContext(0, learner)
	require.NoError(t, err)
	add := promotionTestConfChange(t, base+1, raftpb.ConfChangeAddLearnerNode)
	add.Data, err = proto.Marshal(&raftpb.ConfChange{NodeId: proto.Uint64(3), Type: raftpb.ConfChangeAddLearnerNode.Enum(), Context: ctx})
	require.NoError(t, err)
	promotion := promotionTestConfChange(t, base+2, raftpb.ConfChangeAddNode)
	add.Term, promotion.Term = proto.Uint64(term), proto.Uint64(term)
	activation := store.MVCCActivation{Group: f.request.Group, Lineage: f.request.Lineage, Index: 12,
		Term: 2, EntryDigest: [32]byte{3}, ConfigurationIndex: 10}
	identity := append([]byte("elastickv/mvcc/learner-participation/v1\x00"), activation.Lineage[:]...)
	for _, n := range []uint64{activation.Group, learner.NodeID, add.GetIndex()} {
		identity = binary.BigEndian.AppendUint64(identity, n)
	}
	route := walVerifiedRoute{Node: learner.NodeID, Term: term + 1, Enrollment: add.GetIndex(), Address: "127.0.0.1:8003",
		Identity: sha256.Sum256([]byte(learner.ID)), Signer: sha256.Sum256(f.auth[2].peers[3]), Participation: sha256.Sum256(identity),
		LearnerAdd: raftengine.NewAppliedEntryIdentity(add.GetIndex(), term, int32(add.GetType()), add.GetData()),
		Promotion:  raftengine.NewAppliedEntryIdentity(promotion.GetIndex(), term, int32(promotion.GetType()), promotion.GetData())}
	if change != nil {
		change(&route)
	}
	prepared, err := prepareOpenState(OpenConfig{DataDir: dir, NodeID: 2, LocalID: "n2", LocalAddress: peers[1].Address,
		StateMachine: &testStateMachine{}, Peers: peers, Bootstrap: true})
	require.NoError(t, err)
	snapshot := makeMVCCInstallSnapshotAt(t, dir, activation, base, term)
	snapshot.Metadata.ConfState = &raftpb.ConfState{Voters: []uint64{1, 2}}
	require.NoError(t, persistReadyWithSnapshotPeers(prepared.disk.Persist, etcdraft.Ready{
		Snapshot: snapshot, HardState: &raftpb.HardState{Term: snapshot.Metadata.Term, Commit: snapshot.Metadata.Index},
	}, peers))
	native := testutil.RequireType[*nativeRaftStorage](t, prepared.disk.Persist)
	native.verifiedRouteState = &walVerifiedRouteState{auth: f.auth[2]}
	require.NoError(t, native.saveWithVerifiedRoutes(&raftpb.HardState{Term: proto.Uint64(term + 1), Commit: proto.Uint64(base)},
		[]*raftpb.Entry{add, promotion}, []walVerifiedRoute{route}))
	require.NoError(t, native.Sync())
	require.NoError(t, closePersist(native))
	return route
}

func commitWALPendingPromotion(t *testing.T, dir string, f mvccPromotionTestFixture, route walVerifiedRoute, retained, split bool, address string) {
	t.Helper()
	e := openWALPromotionReceiver(t, dir, f)
	require.Equal(t, uint64(snapshotCrashIndex), e.AppliedIndex())
	require.Zero(t, e.transport.verifiedRoute(3))
	recovered := testutil.RequireType[*nativeRaftStorage](t, e.persist)
	if retained {
		require.Equal(t, map[uint64]walVerifiedRoute{3: route}, recovered.snapshotPendingWALRoutes())
	} else {
		require.Empty(t, recovered.snapshotPendingWALRoutes())
	}

	commit := func(index uint64) {
		t.Helper()
		msg := raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(1), To: proto.Uint64(2),
			Term: proto.Uint64(route.Term), Commit: proto.Uint64(index)}
		wire, err := f.auth[1].signFrame(msg, mvccPeerWireContext{})
		require.NoError(t, err)
		require.NoError(t, e.handleTransportMessage(t.Context(), wire))
		waitMVCCRouteApplied(t, e, index)
	}
	if split {
		commit(route.LearnerAdd.Index)
		require.True(t, mvccPeerIsLearner(e.mvccPeerConf.Load(), 3))
		require.Zero(t, e.transport.verifiedRoute(3))
		require.Equal(t, map[uint64]walVerifiedRoute{3: route}, recovered.snapshotPendingWALRoutes())
	}
	commit(route.Promotion.Index)
	require.True(t, mvccPeerCanVote(e.mvccPeerConf.Load(), 3))
	require.Equal(t, address, e.transport.verifiedRoute(3).peer.Address)
}

func openWALPromotionReceiver(t *testing.T, dir string, f mvccPromotionTestFixture) *Engine {
	t.Helper()
	st, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	return openMVCCRosterBudgetReceiver(t, OpenConfig{
		DataDir: dir, GroupID: f.request.Group, NodeID: 2, LocalID: "n2", LocalAddress: "127.0.0.1:7002",
		StateMachine: kv.NewKvFSMWithHLC(st, kv.NewHLC(), testMVCCActivationAuthorizer(), verifyRouteFixtureStartup(f)),
		peerMVCCAuth: f.auth[2], TickInterval: time.Minute, factoryTransport: true,
	})
}

func TestWALVerifiedRouteAttestation(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	owner := &walVerifiedRouteState{auth: f.auth[1]}
	state := &raftpb.HardState{Term: proto.Uint64(8), Vote: proto.Uint64(2), Commit: proto.Uint64(42)}
	routes := []walVerifiedRoute{{
		Node: 2, Term: 8, Address: "127.0.0.1:7002", Identity: sha256.Sum256([]byte("n2")),
		Signer: sha256.Sum256(f.auth[2].peers[2]),
	}}
	signed, err := owner.encode(state, routes)
	require.NoError(t, err)
	require.Empty(t, state.ProtoReflect().GetUnknown(), "WAL metadata must stay out of the native Ready")
	require.NoError(t, owner.recover(signed))
	require.Equal(t, routes, owner.routes)

	t.Run("future-term", func(t *testing.T) {
		stale := proto.CloneOf(state)
		stale.Term = proto.Uint64(7)
		_, err := owner.encode(stale, routes)
		require.ErrorContains(t, err, "does not match its WAL boundary")
	})
	t.Run("different-replica", func(t *testing.T) {
		other := &walVerifiedRouteState{auth: f.auth[3]}
		require.ErrorContains(t, other.recover(signed), "local signer or lineage")
	})
	t.Run("different-lineage", func(t *testing.T) {
		other := *owner.auth
		other.lineage[0] ^= 1
		require.ErrorContains(t, (&walVerifiedRouteState{auth: &other}).recover(signed), "local signer or lineage")
	})
	t.Run("rollback-at-new-commit", func(t *testing.T) {
		advanced := proto.CloneOf(signed)
		advanced.Commit = proto.Uint64(43)
		require.ErrorContains(t, owner.recover(advanced), "local signer or lineage")
	})
	t.Run("tampered-address", func(t *testing.T) {
		tampered := proto.CloneOf(signed)
		unknown := tampered.ProtoReflect().GetUnknown()
		unknown[len(unknown)-1] ^= 1
		tampered.ProtoReflect().SetUnknown(unknown)
		require.ErrorContains(t, owner.recover(tampered), "local signer or lineage")
	})
}

func TestWALPendingPromotionAttestation(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	owner := &walVerifiedRouteState{auth: f.auth[1]}
	state := &raftpb.HardState{Term: proto.Uint64(8), Vote: proto.Uint64(2), Commit: proto.Uint64(42)}
	promotion := promotionTestConfChange(t, 43, raftpb.ConfChangeAddNode)
	routes := []walVerifiedRoute{
		{Node: 2, Term: 7, Address: "127.0.0.1:7002"},
		{Node: 3, Term: 8, Enrollment: 40, Address: "127.0.0.1:8003",
			Promotion:  raftengine.NewAppliedEntryIdentity(43, 7, int32(promotion.GetType()), promotion.GetData()),
			LearnerAdd: raftengine.NewAppliedEntryIdentity(40, 6, int32(raftpb.EntryConfChangeV2), []byte("add learner"))},
	}
	signed, err := owner.encode(state, routes)
	require.NoError(t, err)
	require.NoError(t, owner.recover(signed))
	require.Equal(t, routes, owner.routes)

	other := *owner.auth
	other.lineage[0] ^= 1
	require.ErrorContains(t, (&walVerifiedRouteState{auth: &other}).recover(signed), "local signer or lineage")
	advanced := proto.CloneOf(signed)
	advanced.Commit = proto.Uint64(43)
	require.ErrorContains(t, owner.recover(advanced), "local signer or lineage")
	_, err = owner.encode(advanced, routes)
	require.ErrorContains(t, err, "does not match its WAL boundary")

	_, payload, err := splitWALVerifiedRoutes(signed)
	require.NoError(t, err)
	addStart := len(payload) - protowire.SizeBytes(len(routes[1].Address)) - walRouteEntryIdentityBytes
	for _, tc := range []struct {
		name   string
		offset int
	}{
		{"promotion digest", addStart - sha256.Size},
		{"learner-add index", addStart + 7},
		{"learner-add term", addStart + 15},
		{"learner-add digest", addStart + 17},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tampered := bytes.Clone(payload)
			tampered[tc.offset] ^= 1
			modified := proto.CloneOf(signed)
			modified.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, walVerifiedRoutesTag, protowire.BytesType), tampered))
			require.ErrorContains(t, owner.recover(modified), "local signer or lineage")
		})
	}

	legacy := legacyPendingRouteHardState(t, owner.auth, state, routes)
	require.NoError(t, owner.recover(legacy))
	require.Equal(t, routes[:1], owner.routes)
	rewritten, err := owner.encode(&raftpb.HardState{Term: proto.Uint64(9), Commit: proto.Uint64(43)}, nil)
	require.NoError(t, err)
	require.NoError(t, owner.recover(rewritten))
	require.Equal(t, routes[:1], owner.routes)
}

// Build the former single-zero format, which signed the promotion but omitted the learner add.
func legacyPendingRouteHardState(t *testing.T, auth *MVCCPeerAuthentication, state *raftpb.HardState, routes []walVerifiedRoute) *raftpb.HardState {
	t.Helper()
	var prefix [8]byte
	body := prefix[:]
	for _, route := range routes {
		base := route
		base.Promotion, base.LearnerAdd = raftengine.AppliedEntryIdentity{}, raftengine.AppliedEntryIdentity{}
		encoded, err := encodeWALVerifiedRoutes([]walVerifiedRoute{base}, auth.member, state.GetTerm(), state.GetCommit())
		require.NoError(t, err)
		body = append(body, encoded[:walVerifiedRouteHeaderBytes]...)
		body = appendWALRouteEntryIdentity(body, route.Promotion)
		body = append(body, encoded[walVerifiedRouteHeaderBytes:]...)
	}
	sig := ed25519.Sign(auth.key, auth.walRouteStatement(state, body))
	out := proto.CloneOf(state)
	other, _, err := splitWALVerifiedRoutes(out)
	require.NoError(t, err)
	out.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(other, walVerifiedRoutesTag, protowire.BytesType), append(sig, body...)))
	return out
}

func TestWALVerifiedRouteRecoveryChecksCommittedMember(t *testing.T) {
	f := newMVCCPromotionTestFixture(t)
	peer := Peer{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageVoter}
	member := raftengine.LearnerSnapshotRequest{Peer: 2, Participation: [32]byte{7}, AddedIndex: 40}
	verified := walVerifiedRoute{
		Node: 2, Term: 8, Enrollment: member.AddedIndex, Participation: member.Participation,
		Address: "127.0.0.1:8002", Identity: sha256.Sum256([]byte(peer.ID)), Signer: sha256.Sum256(f.auth[1].peers[2]),
	}
	for _, tc := range []struct {
		name         string
		change       func(*walVerifiedRoute, *mvccPeerParticipationView)
		readded      bool
		wantVerified bool
	}{
		{name: "continuing voter", wantVerified: true},
		{name: "changed signer", change: func(r *walVerifiedRoute, _ *mvccPeerParticipationView) { r.Signer[0] ^= 1 }},
		{name: "changed peer ID", change: func(r *walVerifiedRoute, _ *mvccPeerParticipationView) { r.Identity[0] ^= 1 }},
		{name: "changed enrollment", change: func(r *walVerifiedRoute, _ *mvccPeerParticipationView) { r.Enrollment-- }},
		{name: "changed participation", change: func(r *walVerifiedRoute, _ *mvccPeerParticipationView) { r.Participation[0] ^= 1 }},
		{name: "removed voter", change: func(_ *walVerifiedRoute, v *mvccPeerParticipationView) { v.conf.Voters = []uint64{1} }},
		{name: "reused bootstrap ID", readded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Engine{
				peerMVCCAuth: f.auth[1], peers: map[uint64]Peer{2: peer}, transport: NewGRPCTransport([]Peer{peer}),
				snapshotAddressUpdates: snapshotAddressUpdates{2: {index: 41, term: 7}},
			}
			view := &mvccPeerParticipationView{
				conf: &raftpb.ConfState{Voters: []uint64{1, 2}}, members: map[uint64]raftengine.LearnerSnapshotRequest{2: member},
			}
			route := verified
			if tc.change != nil {
				tc.change(&route, view)
			}
			if tc.readded {
				delete(view.members, 2)
				route.Enrollment, route.Participation = 0, [32]byte{}
				ctx, err := encodeConfChangeContext(0, peer)
				require.NoError(t, err)
				remove := &raftpb.ConfChange{NodeId: proto.Uint64(2), Type: raftpb.ConfChangeRemoveNode.Enum()}
				add := &raftpb.ConfChange{NodeId: proto.Uint64(2), Type: raftpb.ConfChangeAddLearnerNode.Enum(), Context: ctx}
				promote := &raftpb.ConfChange{NodeId: proto.Uint64(2), Type: raftpb.ConfChangeAddNode.Enum(), Context: ctx}
				var entries []*raftpb.Entry
				for i, change := range []*raftpb.ConfChange{remove, add, promote, promote} {
					kind, payload, err := raftpb.MarshalConfChange(change.AsV2())
					require.NoError(t, err)
					entries = append(entries, &raftpb.Entry{
						Type: kind.Enum(), Index: proto.Uint64(42 + uint64(i)), Term: proto.Uint64(8), Data: payload,
					})
				}
				require.NoError(t, e.snapshotAddressUpdates.replay(view.conf, entries))
				metadata := &raftpb.SnapshotMetadata{Index: proto.Uint64(45), Term: proto.Uint64(8), ConfState: view.conf}
				metadata.ProtoReflect().SetUnknown(e.snapshotAddressUpdates.encode(metadata.GetIndex(), view.conf))
				restored, err := readSnapshotAddressUpdates(metadata)
				require.NoError(t, err)
				require.Equal(t, snapshotAddressUpdate{enrollmentIndex: 43, enrollmentTerm: 8}, restored[2])
				e.snapshotAddressUpdates = restored
			}
			e.restoreWALVerifiedRoute(route, view)
			got, err := e.transport.peerFor(2)
			require.NoError(t, err)
			want := peer.Address
			if tc.wantVerified {
				want = route.Address
			}
			require.Equal(t, want, got.Address)
		})
	}
}

func TestWALVerifiedRouteStorageSelection(t *testing.T) {
	t.Parallel()
	native := &nativeRaftStorage{}
	e := &Engine{
		peerMVCCAuth:             &MVCCPeerAuthentication{},
		pendingWALVerifiedRoutes: []walVerifiedRoute{{Node: 7}},
		pendingWALPromotions:     map[uint64]pendingWALPromotion{7: {}},
	}
	// A wrapper is not a native WAL, even if it embeds all of its methods.
	e.persist = struct{ *nativeRaftStorage }{native}
	require.NoError(t, e.configureWALVerifiedRoutes(&raftpb.HardState{}))
	require.Nil(t, native.verifiedRouteState)
	require.Nil(t, e.takeWALSnapshotVerifiedRoutes(nil))
	require.Len(t, e.pendingWALVerifiedRoutes, 1)
	require.Len(t, e.pendingWALPromotions, 1)
	require.NoError(t, e.restoreWALVerifiedRoutes())

	e.persist = native
	require.Nil(t, e.takeWALSnapshotVerifiedRoutes(nil))
	require.Len(t, e.pendingWALVerifiedRoutes, 1)
	require.Len(t, e.pendingWALPromotions, 1)
	require.NoError(t, e.configureWALVerifiedRoutes(&raftpb.HardState{}))
	require.NotNil(t, native.verifiedRouteState)
	require.Nil(t, e.takeWALSnapshotVerifiedRoutes(nil))
	require.Nil(t, e.pendingWALVerifiedRoutes)
	require.Nil(t, e.pendingWALPromotions)
}
