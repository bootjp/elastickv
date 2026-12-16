package etcd

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestMVCCVerifiedRouteDurability(t *testing.T) {
	for _, async := range []bool{false, true} {
		for _, mode := range []string{
			"snapshot-crash", "proofless-snapshot", "snapshot-participation-mismatch",
			"promotion-append", "promotion-crash", "promotion-replay", "promotion-no-endpoint",
			"promotion-uncommitted-crash", "promotion-overwritten-crash",
			"promotion-snapshot-crash", "promotion-snapshot-mismatch-crash",
		} {
			t.Run(mode+"/async="+strconv.FormatBool(async), func(t *testing.T) {
				root := t.TempDir()
				f := newMVCCRouteDurabilityFixture(t, root, async, mode)
				if f.crash() {
					f.killDuringDelivery(t, root)
				} else {
					f.deliver(t)
				}
				if mode == "promotion-overwritten-crash" {
					f.replacePendingPromotion(t)
				}
				f.checkReopen(t)
				f.checkReopen(t)
			})
		}
	}
}

func TestMVCCPendingPromotionRouteSnapshotCrash(t *testing.T) {
	for _, async := range []bool{false, true} {
		for _, mode := range []string{"exact", "same-sender", "missing", "conflicting", "stale-add", "paired-add-mismatch", "legacy-wal", "wrong-participation", "still-learner"} {
			t.Run(mode+"/async="+strconv.FormatBool(async), func(t *testing.T) {
				root := t.TempDir()
				first := newMVCCRouteDurabilityFixture(t, root, async, "promotion-uncommitted-crash")
				first.killDuringDelivery(t, root)
				if mode == "legacy-wal" {
					first.rewritePendingRouteAsLegacy(t)
				}

				next := newMVCCRouteDurabilityFixture(t, root, async, "promotion-snapshot-successor-"+mode)
				next.killDuringDelivery(t, root)
				next.checkReopen(t)
				next.checkReopen(t)
			})
		}
	}
}

func TestMVCCRejectedPendingPromotionRecovery(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run("async="+strconv.FormatBool(async), func(t *testing.T) {
			t.Run("commit-after-pin-change", func(t *testing.T) {
				root := t.TempDir()
				f := newMVCCRouteDurabilityFixture(t, root, async, "promotion-uncommitted-crash")
				f.killDuringDelivery(t, root)
				f = f.withChangedSenderPin(t)
				t.Run("commit", f.checkRejectedPromotionCommit)
				t.Run("reopen", f.checkRejectedPromotionCommit)
			})
			t.Run("crash-after-recovery", func(t *testing.T) {
				root := t.TempDir()
				f := newMVCCRouteDurabilityFixture(t, root, async, "promotion-uncommitted-crash")
				f.killDuringDelivery(t, root)
				recovery := f
				recovery.mode = "promotion-rejected-recovery-crash"
				recovery.killDuringDelivery(t, root)
				recovery.killDuringDelivery(t, root)
				// Restore the original pin. The rejected route must stay gone
				// even though its signature and enrollment match again.
				t.Run("commit", f.checkRejectedPromotionCommit)
				t.Run("reopen", f.checkRejectedPromotionCommit)
			})
		})
	}
}

func (f mvccRouteDurabilityFixture) withChangedSenderPin(t *testing.T) mvccRouteDurabilityFixture {
	t.Helper()
	auth := f.cfg.peerMVCCAuth
	keys := make(map[uint64][]byte, len(auth.peers))
	for id, pin := range auth.peers {
		keys[id] = pin
	}
	seed := f.keys.auth[3].key.Seed()
	seed[0] ^= 1
	keys[3] = ed25519.NewKeyFromSeed(seed)[ed25519.SeedSize:]
	var err error
	f.cfg.peerMVCCAuth, err = NewMVCCPeerAuthentication(auth.group, auth.lineage, auth.member, auth.key, keys)
	require.NoError(t, err)
	return f
}

func (f mvccRouteDurabilityFixture) checkRejectedPromotionCommit(t *testing.T) {
	t.Helper()
	e, _ := f.open(t, false, false)
	if e.AppliedIndex() == snapshotCrashIndex {
		// An existing voter commits the promotion without refreshing the route.
		f.commitRecoveredPromotion(t, e, 1, 6, nil)
	}
	waitMVCCRouteApplied(t, e, snapshotCrashIndex+1)
	require.True(t, mvccPeerCanVote(e.mvccPeerConf.Load(), 3))
	peer, err := e.transport.peerFor(3)
	require.NoError(t, err)
	require.Equal(t, f.cfg.Peers[2].Address, peer.Address)
}

func (f mvccRouteDurabilityFixture) rewritePendingRouteAsLegacy(t *testing.T) {
	t.Helper()
	t.Run("write-legacy-wal", func(t *testing.T) {
		e, _ := f.open(t, false, false)
		native := testutil.RequireType[*nativeRaftStorage](t, e.persist)
		native.mu.Lock()
		defer native.mu.Unlock()
		state := native.verifiedRouteState
		require.Condition(t, func() bool {
			for _, route := range state.routes {
				if route.Node == 3 && route.Promotion.Index == snapshotCrashIndex+1 {
					return true
				}
			}
			return false
		})
		require.NoError(t, native.saveLocked(legacyPendingRouteHardState(t, state.auth, state.state, state.routes), nil))
	})
}

func (f mvccRouteDurabilityFixture) killDuringDelivery(t *testing.T, root string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMVCCVerifiedRouteCrashChild$")
	cmd.Env = append(os.Environ(), "ELASTICKV_ROUTE_CRASH_DIR="+root,
		"ELASTICKV_ROUTE_CRASH_ASYNC="+strconv.FormatBool(f.cfg.asyncMVCCStorage), "ELASTICKV_ROUTE_CRASH_MODE="+f.mode)
	out, err := cmd.CombinedOutput()
	var killed *exec.ExitError
	require.ErrorAs(t, err, &killed, "%s", out)
	require.Equal(t, syscall.SIGKILL, testutil.RequireType[syscall.WaitStatus](t, killed.Sys()).Signal(), "%s", out)
}

func TestMVCCVerifiedRouteCrashChild(t *testing.T) {
	root := os.Getenv("ELASTICKV_ROUTE_CRASH_DIR")
	if root == "" {
		t.Skip("requires the route crash fixture")
	}
	mode := os.Getenv("ELASTICKV_ROUTE_CRASH_MODE")
	f := newMVCCRouteDurabilityFixture(t, root, os.Getenv("ELASTICKV_ROUTE_CRASH_ASYNC") == "true", mode)
	switch {
	case mode == "promotion-rejected-recovery-crash":
		f.withChangedSenderPin(t).open(t, false, false)
		stopSnapshotCrashProcess()
	case f.successorSnapshot():
		f.deliverSuccessorSnapshot(t)
	default:
		f.deliver(t)
	}
	t.Fatal("route publication missed the crash point")
}

type mvccRouteDurabilityFixture struct {
	cfg       OpenConfig
	provision string
	keys      mvccPromotionTestFixture
	request   raftengine.LearnerSnapshotRequest
	sender    raftengine.LearnerSnapshotRequest
	activate  raftengine.AppliedEntryIdentity
	moved     string
	mode      string
}

func newMVCCRouteDurabilityFixture(t *testing.T, root string, async bool, mode string) mvccRouteDurabilityFixture {
	t.Helper()
	keys := newMVCCPromotionTestFixture(t)
	sender := keys.request
	sender.AddedIndex, sender.Minimum = 20, 20
	request := sender
	request.Peer, request.AddedIndex, request.Minimum, request.Participation = 2, 21, 21, [32]byte{2}
	dir, provision := filepath.Join(root, "raft"), filepath.Join(root, "provision")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.MkdirAll(provision, 0o700))
	peers := []Peer{
		{NodeID: 1, ID: "n1", Address: "127.0.0.1:7001", Suffrage: SuffrageVoter},
		{NodeID: 2, ID: "n2", Address: "127.0.0.1:7002", Suffrage: SuffrageLearner},
		{NodeID: 3, ID: "n3", Address: "127.0.0.1:7003", Suffrage: SuffrageVoter},
	}
	if strings.HasPrefix(mode, "promotion-") {
		peers[2].Suffrage = SuffrageLearner
	}
	cfg := OpenConfig{DataDir: dir, NodeID: 2, LocalID: peers[1].ID, LocalAddress: peers[1].Address,
		Peers: peers, TickInterval: time.Minute, peerMVCCAuth: keys.auth[2], asyncMVCCStorage: async}
	return mvccRouteDurabilityFixture{cfg: cfg, provision: provision, keys: keys, request: request, sender: sender,
		activate: raftengine.AppliedEntryIdentity{Index: 12, Term: 2, Digest: [32]byte{3}},
		moved:    "127.0.0.1:7993", mode: mode}
}

func (f mvccRouteDurabilityFixture) open(t *testing.T, join, crash bool) (*Engine, store.MVCCStore) {
	t.Helper()
	cfg := f.cfg
	owner, err := AcquireRaftDirectoryOwnership(cfg.DataDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	cfg.directoryOwnership = owner
	if join {
		enrollment := raftengine.MVCCLearnerEnrollment{Request: f.request, Activation: f.activate, Voters: []uint64{1}}
		if !f.promotion() {
			enrollment.Voters = append(enrollment.Voters, 3)
			enrollment.SenderGenerations = map[uint64][32]byte{3: f.sender.Participation}
		}
		require.NoError(t, ProvisionMVCCLearner(t.Context(), cfg.DataDir, f.provision, owner, enrollment))
	}
	cfg.Transport = NewGRPCTransport(f.cfg.Peers)
	e, st, err := openFreshLearnerTestWithStore(t, cfg, f.provision, true, crash && f.mode == "snapshot-crash", func(st store.MVCCStore) store.MVCCStore {
		if !crash || !f.promotion() {
			return st
		}
		if f.promotionSnapshot() {
			return laterRouteSnapshotCrashStore{testutil.RequireType[waitingLearnerSnapshotStore](t, st)}
		}
		return promotionRouteCrashStore{
			waitingLearnerSnapshotStore: testutil.RequireType[waitingLearnerSnapshotStore](t, st),
			applier:                     testutil.RequireType[store.RaftEntryApplier](t, st),
			before:                      f.mode == "promotion-replay",
		}
	})
	if st != nil {
		t.Cleanup(func() { require.NoError(t, st.Close()) })
	}
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, e.Close()) })
	ctx, cancel := context.WithTimeout(t.Context(), mvccLearnerTestWait)
	defer cancel()
	require.NoError(t, e.WaitStarted(ctx))
	return e, st
}

func (f mvccRouteDurabilityFixture) deliver(t *testing.T) {
	t.Helper()
	// The directory lock must be released before the parent reopens the receiver.
	t.Run("receive", func(t *testing.T) {
		crash := f.crash()
		e, _ := f.open(t, true, crash)
		term := uint64(4)
		if !crash && !f.promotion() {
			// A candidate can win with an already-updated voter without having
			// received the grant needed to speak to a voter still lagging.
			candidate := f.keys.node(t, 3, snapshotCrashIndex, f.keys.after, &f.keys.receipt)
			supporter := f.keys.node(t, 1, snapshotCrashIndex, f.keys.after, nil)
			campaignMVCCPromotedLeader(t, candidate, supporter)
			require.Equal(t, etcdraft.StateLeader, candidate.rawNode.BasicStatus().RaftState)
			require.NoFileExists(t, candidate.mvccPromotionProofPath(3))
			term = candidate.rawNode.BasicStatus().GetTerm()
		}
		f.installSnapshot(t, e, term, f.mode == "snapshot-crash")
		if f.promotionSnapshot() {
			f.deliverSnapshot(t, e, snapshotCrashIndex+2, term+1, f.promotionProof(t, e, term), true)
		} else if f.promotion() {
			f.commitPromotion(t, e, term)
		}
		route, err := e.transport.peerFor(3)
		require.NoError(t, err)
		require.Equal(t, f.expectedAddress(), route.Address)
	})
}

func (f mvccRouteDurabilityFixture) successorSnapshot() bool {
	return strings.HasPrefix(f.mode, "promotion-snapshot-successor-")
}

func (f mvccRouteDurabilityFixture) deliverSuccessorSnapshot(t *testing.T) {
	t.Helper()
	e, _ := f.open(t, false, true)
	require.Equal(t, uint64(snapshotCrashIndex), e.AppliedIndex())
	require.False(t, mvccPeerCanVote(e.mvccPeerConf.Load(), 3))
	peer, err := e.transport.peerFor(3)
	require.NoError(t, err)
	require.Equal(t, f.cfg.Peers[2].Address, peer.Address)

	const term = 6
	const index = snapshotCrashIndex + 2
	activation := store.MVCCActivation{Group: f.request.Group, Index: f.activate.Index, Term: f.activate.Term,
		EntryDigest: f.activate.Digest, ConfigurationIndex: 10, Lineage: f.request.Lineage}
	receipt := f.promotionReceipt(t, e, 4)
	snapshot := makeMVCCInstallSnapshotWithControl(t, f.cfg.DataDir, activation, index, 4,
		func(st store.MVCCStore) { f.stageSuccessorReceipt(t, st, receipt) }, f.sender, f.request)
	snapshot.Metadata.Term = proto.Uint64(term)
	peers := append([]Peer(nil), f.cfg.Peers...)
	snapshot.Metadata.ConfState = &raftpb.ConfState{Voters: []uint64{1}, Learners: []uint64{2, 3}}
	if f.mode != "promotion-snapshot-successor-still-learner" {
		snapshot.Metadata.ConfState.Voters, snapshot.Metadata.ConfState.Learners = []uint64{1, 3}, []uint64{2}
		peers[2].Suffrage = SuffrageVoter
	}
	from := uint64(1)
	frame := mvccPeerWireContext{SenderID: peers[0].ID, SenderAddress: "127.0.0.1:7991", SnapshotPeers: peers,
		Participation: mvccPeerParticipation{To: f.request.Participation}}
	if f.mode == "promotion-snapshot-successor-same-sender" {
		from = 3
		frame.SenderID, frame.SenderAddress, frame.Participation.From = peers[2].ID, f.expectedAddress(), f.sender.Participation
		frame.Promotion = f.promotionProof(t, e, 4)
	}
	msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(from), To: proto.Uint64(2), Term: proto.Uint64(term), Snapshot: snapshot}
	frame.Payload, err = e.mvccPeerSnapshotDigest(t.Context(), msg)
	require.NoError(t, err)
	wire, err := f.keys.auth[from].signFrame(msg, frame)
	require.NoError(t, err)
	require.NoError(t, e.handleTransportMessage(t.Context(), wire))
	waitMVCCRouteApplied(t, e, index)
}

func (f mvccRouteDurabilityFixture) stageSuccessorReceipt(t *testing.T, st store.MVCCStore, receipt raftengine.MVCCLearnerPromotionReceipt) {
	t.Helper()
	promotion := receipt.Promotion
	switch f.mode {
	case "promotion-snapshot-successor-conflicting":
		receipt.Promotion.Term++
	case "promotion-snapshot-successor-stale-add":
		receipt.Add.Digest[0] ^= 1
	case "promotion-snapshot-successor-paired-add-mismatch":
		require.Equal(t, uint64(4), receipt.Add.Term)
		receipt.Add.Term = 3
	case "promotion-snapshot-successor-wrong-participation":
		receipt.Participation[0] ^= 1
	}
	body, err := json.Marshal(receipt)
	require.NoError(t, err)
	identity, err := json.Marshal(promotion)
	require.NoError(t, err)
	metadata := testutil.RequireType[store.RaftControlMetadataStore](t, st)
	applier := testutil.RequireType[store.RaftEntryApplier](t, st)
	require.NoError(t, applier.ApplyRaftEntry(t.Context(), promotion.Index, func(ctx context.Context) error {
		if f.mode == "promotion-snapshot-successor-paired-add-mismatch" {
			add, err := json.Marshal(receipt.Add)
			require.NoError(t, err)
			if err := metadata.StageRaftControlMetadata(ctx, []byte(store.RaftControlReceiptKeyPrefix+"mvcc/learner-add-identity/v1/3"), add); err != nil {
				return err
			}
		}
		if err := metadata.StageRaftControlMetadata(ctx, []byte(store.RaftControlReceiptKeyPrefix+"mvcc/learner-promotion-identity/v1/3"), identity); err != nil {
			return err
		}
		if f.mode == "promotion-snapshot-successor-missing" {
			return nil
		}
		return metadata.StageRaftControlMetadata(ctx, []byte(store.RaftControlReceiptKeyPrefix+"mvcc/learner-promotion/v1/3"), body)
	}))
}

func (f mvccRouteDurabilityFixture) installSnapshot(t *testing.T, e *Engine, term uint64, withGrant bool) {
	t.Helper()
	var proof []byte
	if withGrant {
		proof = snapshotRoutesPromotionProof(t, f.keys.auth[1], f.keys.receipt, f.sender.AddedIndex, f.sender.AddedIndex+1)
	}
	f.deliverSnapshot(t, e, snapshotCrashIndex, term, proof, !f.promotion())
}

func (f mvccRouteDurabilityFixture) deliverSnapshot(t *testing.T, e *Engine, index, term uint64, proof []byte, promoted bool) {
	t.Helper()
	activation := store.MVCCActivation{Group: f.request.Group, Index: f.activate.Index, Term: f.activate.Term,
		EntryDigest: f.activate.Digest, ConfigurationIndex: 10, Lineage: f.request.Lineage}
	installed := f.sender
	if f.mode == "snapshot-participation-mismatch" || (f.mode == "promotion-snapshot-mismatch-crash" && promoted) {
		installed.Participation[0] ^= 1
	}
	snapshot := makeMVCCInstallSnapshotAt(t, f.cfg.DataDir, activation, index, term, installed, f.request)
	conf := &raftpb.ConfState{Voters: []uint64{1, 3}, Learners: []uint64{2}}
	from := uint64(3)
	frame := mvccPeerWireContext{Participation: mvccPeerParticipation{From: f.sender.Participation, To: f.request.Participation},
		SenderID: "n3", SenderAddress: f.moved, SnapshotPeers: append([]Peer(nil), f.cfg.Peers...), Promotion: proof}
	if promoted {
		frame.SnapshotPeers[2].Suffrage = SuffrageVoter
	} else {
		conf.Voters, conf.Learners = []uint64{1}, []uint64{2, 3}
		from = 1
		frame.Participation.From, frame.SenderID, frame.SenderAddress = [32]byte{}, "n1", f.cfg.Peers[0].Address
	}
	snapshot.Metadata.ConfState = conf
	msg := raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(from), To: proto.Uint64(2),
		Term: proto.Uint64(term), Snapshot: snapshot}
	var err error
	frame.Payload, err = e.mvccPeerSnapshotDigest(t.Context(), msg)
	require.NoError(t, err)
	wire, err := f.keys.auth[from].signFrame(msg, frame)
	require.NoError(t, err)
	require.NoError(t, e.handleTransportMessage(t.Context(), wire))
	waitMVCCRouteApplied(t, e, index)
}

func (f mvccRouteDurabilityFixture) promotionProof(t *testing.T, e *Engine, term uint64) []byte {
	t.Helper()
	return f.keys.signedProof(t, f.keys.auth[1].promotionStatement(f.promotionReceipt(t, e, term), 1), 1)
}

func (f mvccRouteDurabilityFixture) promotionReceipt(t *testing.T, e *Engine, term uint64) raftengine.MVCCLearnerPromotionReceipt {
	t.Helper()
	promotion := promotionTestConfChange(t, snapshotCrashIndex+1, raftpb.ConfChangeAddNode)
	promotion.Term = proto.Uint64(term)
	before := raftengine.NativeConfiguration{Index: snapshotCrashIndex, Voters: []uint64{1}, Learners: []uint64{2, 3}}
	after := raftengine.NativeConfiguration{Index: promotion.GetIndex(), Voters: []uint64{1, 3}, Learners: []uint64{2}}
	transition := mvccPromotionTransition(&before, after)
	require.NotNil(t, transition)
	fsm := testutil.RequireType[raftengine.MVCCLearnerPromotionStateMachine](t, e.fsm)
	add, ok, err := fsm.MVCCLearnerAddIdentity(t.Context(), 3)
	require.NoError(t, err)
	require.True(t, ok)
	return raftengine.MVCCLearnerPromotionReceipt{MVCCLearnerPromotionTransition: *transition, Add: add,
		Promotion:     raftengine.NewAppliedEntryIdentity(promotion.GetIndex(), term, int32(promotion.GetType()), promotion.GetData()),
		Participation: f.sender.Participation, Voters: map[uint64][32]byte{1: {}}}
}

func (f mvccRouteDurabilityFixture) commitPromotion(t *testing.T, e *Engine, term uint64) {
	t.Helper()
	promotion := promotionTestConfChange(t, snapshotCrashIndex+1, raftpb.ConfChangeAddNode)
	promotion.Term = proto.Uint64(term)
	proof := f.promotionProof(t, e, term)
	msg := raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(3), To: proto.Uint64(2), Term: proto.Uint64(term + 1),
		Index: proto.Uint64(snapshotCrashIndex), LogTerm: proto.Uint64(term), Commit: promotion.Index, Entries: []*raftpb.Entry{promotion}}
	frame := mvccPeerWireContext{SenderID: "n3", SenderAddress: f.moved, Promotion: proof,
		Participation: mvccPeerParticipation{From: f.sender.Participation, To: f.request.Participation}}
	f.deliverPromotionFrames(t, e, msg, frame)
	waitMVCCRouteApplied(t, e, promotion.GetIndex())

	// The first verified endpoint for this term wins even if the now-applied
	// voter sends another signed endpoint without the promotion grant.
	msg.Index, msg.LogTerm = promotion.Index, promotion.Term
	msg.Commit = proto.Uint64(promotion.GetIndex() + 1)
	msg.Entries = []*raftpb.Entry{mvccSnapshotValueEntry(t, msg.GetCommit(), msg.GetTerm(), 3, "after promotion")}
	later, err := f.keys.auth[3].signFrame(msg, mvccPeerWireContext{SenderID: "n3", SenderAddress: "127.0.0.1:7893",
		Participation: mvccPeerParticipation{From: f.sender.Participation, To: f.request.Participation}})
	require.NoError(t, err)
	require.NoError(t, e.handleTransportMessage(t.Context(), later))
	waitMVCCRouteApplied(t, e, msg.GetCommit())
}

func (f mvccRouteDurabilityFixture) deliverPromotionFrames(t *testing.T, e *Engine, msg raftpb.Message, frame mvccPeerWireContext) {
	t.Helper()
	send := func(msg raftpb.Message, frame mvccPeerWireContext) {
		t.Helper()
		wire, err := f.keys.auth[3].signFrame(msg, frame)
		require.NoError(t, err)
		require.NoError(t, e.handleTransportMessage(t.Context(), wire))
	}
	switch f.mode {
	case "promotion-no-endpoint":
		frame.SenderID, frame.SenderAddress = "", ""
	case "promotion-replay", "promotion-uncommitted-crash", "promotion-overwritten-crash":
		uncommitted := raftpb.Message{Type: msg.Type, From: msg.From, To: msg.To, Term: msg.Term,
			Index: msg.Index, LogTerm: msg.LogTerm, Commit: msg.Index, Entries: msg.Entries}
		send(uncommitted, frame)
		require.Eventually(t, func() bool {
			native := testutil.RequireType[*nativeRaftStorage](t, e.persist)
			native.mu.Lock()
			defer native.mu.Unlock()
			boundary := native.mvccJournal.current.Boundary
			return boundary.Last == msg.GetCommit() && boundary.Commit == msg.GetIndex()
		}, mvccLearnerTestWait, 10*time.Millisecond)
		if f.mode != "promotion-replay" {
			stopSnapshotCrashProcess()
		}
		// A separate commit-only heartbeat carries no endpoint. The earlier
		// signed append is the sole authority for the recovered address.
		frame.SenderID, frame.SenderAddress = "", ""
		msg.Type, msg.Entries = raftpb.MsgHeartbeat.Enum(), nil
	}
	send(msg, frame)
}

func (f mvccRouteDurabilityFixture) checkReopen(t *testing.T) {
	t.Helper()
	t.Run("reopen", func(t *testing.T) {
		e, st := f.open(t, false, false)
		index := uint64(snapshotCrashIndex)
		switch {
		case f.promotionSnapshot() || f.promotion() && !f.crash():
			index += 2
		case f.promotion():
			index++
		}
		if e.AppliedIndex() == snapshotCrashIndex {
			switch f.mode {
			case "promotion-uncommitted-crash":
				f.commitRecoveredPromotion(t, e, 3, 5, f.promotionProof(t, e, 4))
			case "promotion-overwritten-crash":
				f.commitRecoveredPromotion(t, e, 1, 6, nil)
			}
		}
		waitMVCCRouteApplied(t, e, index)
		require.Equal(t, f.mode != "promotion-snapshot-successor-still-learner", mvccPeerCanVote(e.mvccPeerConf.Load(), 3))
		value, err := st.GetAt(t.Context(), []byte("key"), 2)
		require.NoError(t, err)
		require.Equal(t, "received", string(value))
		route, err := e.transport.peerFor(3)
		require.NoError(t, err)
		require.Equal(t, f.expectedAddress(), route.Address)
		if f.successorSnapshot() {
			f.checkSuccessorRoutes(t, e)
		}
	})
}

func (f mvccRouteDurabilityFixture) checkSuccessorRoutes(t *testing.T, e *Engine) {
	t.Helper()
	if f.mode != "promotion-snapshot-successor-same-sender" {
		sender, err := e.transport.peerFor(1)
		require.NoError(t, err)
		require.Equal(t, "127.0.0.1:7991", sender.Address)
	}
	native := testutil.RequireType[*nativeRaftStorage](t, e.persist)
	native.mu.Lock()
	defer native.mu.Unlock()
	var address string
	for _, route := range native.verifiedRouteState.routes {
		if route.Node == 3 {
			require.Zero(t, route.Promotion)
			address = route.Address
		}
	}
	if f.expectedAddress() == f.cfg.Peers[2].Address {
		require.Empty(t, address)
	} else {
		require.Equal(t, f.expectedAddress(), address)
	}
}

// A new leader can replace the uncommitted promotion with a different
// promotion at the same index. Its endpoint must not inherit the old proof.
func (f mvccRouteDurabilityFixture) replacePendingPromotion(t *testing.T) {
	t.Helper()
	t.Run("replace-uncommitted-entry", func(t *testing.T) {
		e, _ := f.open(t, false, false)
		native := testutil.RequireType[*nativeRaftStorage](t, e.persist)
		native.mu.Lock()
		routes := append([]walVerifiedRoute(nil), native.verifiedRouteState.routes...)
		native.mu.Unlock()
		add := f.promotionReceipt(t, e, 4).Add
		require.Contains(t, routes, walVerifiedRoute{
			Node: 3, Term: 5, Enrollment: f.sender.AddedIndex, Address: f.moved,
			Identity: sha256.Sum256([]byte("n3")), Signer: sha256.Sum256(f.keys.auth[3].peers[3]),
			Participation: f.sender.Participation,
			LearnerAdd:    add,
			Promotion: raftengine.NewAppliedEntryIdentity(snapshotCrashIndex+1, 4, int32(raftpb.EntryConfChange),
				promotionTestConfChange(t, snapshotCrashIndex+1, raftpb.ConfChangeAddNode).GetData()),
		})
		replacement := promotionTestConfChange(t, snapshotCrashIndex+1, raftpb.ConfChangeAddNode)
		replacement.Term = proto.Uint64(6)
		f.sendFrame(t, e, raftpb.Message{Type: raftpb.MsgApp.Enum(), From: proto.Uint64(1), To: proto.Uint64(2),
			Term: proto.Uint64(6), Index: proto.Uint64(snapshotCrashIndex), LogTerm: proto.Uint64(4),
			Commit: proto.Uint64(snapshotCrashIndex), Entries: []*raftpb.Entry{replacement}}, nil)
		require.Eventually(t, func() bool {
			native.mu.Lock()
			defer native.mu.Unlock()
			return native.verifiedRouteState.state.GetTerm() == 6
		}, mvccLearnerTestWait, 10*time.Millisecond)
		native.mu.Lock()
		routes = append(routes[:0], native.verifiedRouteState.routes...)
		native.mu.Unlock()
		for _, route := range routes {
			require.NotEqual(t, uint64(3), route.Node)
		}
	})
}

func (f mvccRouteDurabilityFixture) commitRecoveredPromotion(t *testing.T, e *Engine, from, term uint64, proof []byte) {
	t.Helper()
	require.False(t, mvccPeerCanVote(e.mvccPeerConf.Load(), 3))
	peer, err := e.transport.peerFor(3)
	require.NoError(t, err)
	require.Equal(t, f.cfg.Peers[2].Address, peer.Address)
	f.sendFrame(t, e, raftpb.Message{Type: raftpb.MsgHeartbeat.Enum(), From: proto.Uint64(from), To: proto.Uint64(2),
		Term: proto.Uint64(term), Commit: proto.Uint64(snapshotCrashIndex + 1)}, proof)
}

func (f mvccRouteDurabilityFixture) sendFrame(t *testing.T, e *Engine, msg raftpb.Message, proof []byte) {
	t.Helper()
	frame := mvccPeerWireContext{Promotion: proof,
		Participation: mvccPeerParticipation{To: f.request.Participation}}
	if msg.GetFrom() == 3 {
		frame.Participation.From = f.sender.Participation
	}
	wire, err := f.keys.auth[msg.GetFrom()].signFrame(msg, frame)
	require.NoError(t, err)
	require.NoError(t, e.handleTransportMessage(t.Context(), wire))
}

func (f mvccRouteDurabilityFixture) promotionSnapshot() bool {
	return strings.HasPrefix(f.mode, "promotion-snapshot-")
}

func (f mvccRouteDurabilityFixture) promotion() bool {
	return strings.HasPrefix(f.mode, "promotion-")
}

func (f mvccRouteDurabilityFixture) crash() bool {
	switch f.mode {
	case "snapshot-crash", "promotion-crash", "promotion-replay", "promotion-no-endpoint",
		"promotion-uncommitted-crash", "promotion-overwritten-crash", "promotion-snapshot-crash", "promotion-snapshot-mismatch-crash":
		return true
	default:
		return false
	}
}

func (f mvccRouteDurabilityFixture) expectedAddress() string {
	if f.successorSnapshot() {
		switch f.mode {
		case "promotion-snapshot-successor-exact":
			return f.moved
		case "promotion-snapshot-successor-same-sender":
			return "127.0.0.1:7893"
		default:
			return f.cfg.Peers[2].Address
		}
	}
	switch f.mode {
	case "snapshot-participation-mismatch", "promotion-no-endpoint", "promotion-overwritten-crash", "promotion-snapshot-mismatch-crash":
		return f.cfg.Peers[2].Address
	}
	return f.moved
}

func waitMVCCRouteApplied(t *testing.T, e *Engine, index uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		return e.currentError() != nil || e.AppliedIndex() == index && !e.ReadinessState().Restoring
	}, mvccLearnerTestWait, 10*time.Millisecond)
	require.NoError(t, e.currentError())
	require.Equal(t, index, e.AppliedIndex())
}

type promotionRouteCrashStore struct {
	waitingLearnerSnapshotStore
	applier store.RaftEntryApplier
	before  bool
}

func (s promotionRouteCrashStore) ApplyRaftEntry(ctx context.Context, index uint64, apply func(context.Context) error) error {
	if index != snapshotCrashIndex+1 {
		return s.applier.ApplyRaftEntry(ctx, index, apply)
	}
	if s.before {
		stopSnapshotCrashProcess()
	}
	err := s.applier.ApplyRaftEntry(ctx, index, apply)
	if err == nil {
		stopSnapshotCrashProcess()
	}
	return err
}

type laterRouteSnapshotCrashStore struct{ waitingLearnerSnapshotStore }

func (s laterRouteSnapshotCrashStore) RestorePendingRaftSnapshotCandidateTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(store.MVCCStore) error, complete func() error, checkpoint encryption.SnapshotCheckpoint,
	compiler store.VersionRetirementCompiler, finalize func(store.SnapshotGenerationReader) error,
) (*store.PendingSnapshotGeneration, error) {
	target := s.waitingLearnerSnapshotStore
	if index > snapshotCrashIndex {
		target = waitingLearnerPowerCutStore(s)
	}
	return target.RestorePendingRaftSnapshotCandidateTail(r, index, commit, stamp, apply, complete, checkpoint, compiler, finalize)
}
