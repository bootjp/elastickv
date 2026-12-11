package clusterbootstrap

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type snapshotMetadata func([]byte) ([]byte, error)

func (r snapshotMetadata) ReadRaftControlMetadata(_ context.Context, k []byte) ([]byte, error) {
	return r(k)
}

func TestActivatedV1ImageChecksSuffrage(t *testing.T) {
	cfg, intent, startup := bootstrapStartupFixture()
	intent.Floor = raftbootstrap.Floor{ActivationIndex: 2, Generation: 1}
	peers := []etcd.Peer{{ID: startup.LocalID, NodeID: cfg.Local.Member, Address: cfg.Local.Address, Suffrage: etcd.SuffrageVoter}}
	for _, n := range []int{2, 3} {
		name := "n" + strconv.Itoa(n)
		node := cfg.Local
		node.Member, node.Address = etcd.DeriveNodeID(name), "localhost:"+strconv.Itoa(50050+n)
		cfg.Provisions = append(cfg.Provisions, peersession.Provision{Node: node, Groups: []uint64{intent.Identity.Group}})
		intent.Baseline.Members = append(intent.Baseline.Members, raftbootstrap.Member{ID: node.Member, Address: node.Address, PublicKeyDigest: node.Key})
		intent.Baseline.State.Voters = append(intent.Baseline.State.Voters, node.Member)
		peers = append(peers, etcd.Peer{ID: name, NodeID: node.Member, Address: node.Address, Suffrage: etcd.SuffrageVoter})
	}
	spec := GroupBootstrapSpec{Config: cfg, Intent: intent}
	id := etcd.WALIdentity{Identity: intent.Identity}
	check := func() error {
		return spec.validateActivationImage(peers, etcd.SnapshotCut{Index: 3, Term: 1}, strings.NewReader("EKVPBBL1"), id, nil, nil)
	}
	require.NoError(t, check())
	peers[2].Suffrage = etcd.SuffrageLearner
	require.ErrorIs(t, check(), raftbootstrap.ErrInconsistent)
}

func activatedTSOFixture(t *testing.T) (GroupBootstrapSpec, etcd.WALIdentity, raftbootstrap.PolicyRecord, []etcd.Peer) {
	t.Helper()
	cfg, intent, startup := bootstrapStartupFixture()
	intent.Identity.Group = 0
	cfg.Provisions[0].Groups = []uint64{0}
	intent.BaselineKind = raftbootstrap.Accepted
	intent.Baseline.Index = 3
	intent.Floor = raftbootstrap.Floor{ActivationIndex: 5, Generation: 1}
	second := cfg.Local
	second.Member, second.Address = etcd.DeriveNodeID("n2"), "localhost:50052"
	cfg.Provisions = append(cfg.Provisions, peersession.Provision{Node: second, Groups: []uint64{0}})
	intent.Baseline.Members = append(intent.Baseline.Members, raftbootstrap.Member{ID: second.Member, Address: second.Address, PublicKeyDigest: second.Key})
	intent.Baseline.State.Voters = append(intent.Baseline.State.Voters, second.Member)
	baseline, err := raftbootstrap.ConfigurationDigest(intent.Baseline)
	require.NoError(t, err)
	dir := t.TempDir()
	spec := GroupBootstrapSpec{Config: cfg, Intent: intent, Dir: dir, Files: raftbootstrap.NewStore(dir)}
	id := etcd.WALIdentity{NodeID: cfg.Local.Member, Identity: intent.Identity, BaselineDigest: baseline}
	projection := raftbootstrap.Policy{Identity: id.Identity, BaselineDigest: baseline, Minimum: intent.Minimum, Floor: intent.Floor}
	require.NoError(t, spec.Files.Publish(intent, raftbootstrap.Evidence{Identity: &id.Identity, BaselineDigest: &baseline, RaftState: raftbootstrap.Intact, Policy: &projection}))
	policy := raftbootstrap.PolicyRecord{Version: raftbootstrap.PolicyVersion, Identity: id.Identity,
		BaselineDigest: baseline, Minimum: intent.Minimum, ActivationIndex: 5, Generation: 1,
		LastConfigurationIndex: 3, Configuration: intent.Baseline}
	policy.Configuration.Members = slices.Clone(intent.Baseline.Members)
	peers := []etcd.Peer{{ID: startup.LocalID, NodeID: cfg.Local.Member, Address: cfg.Local.Address, Suffrage: etcd.SuffrageVoter}}
	peers = append(peers, etcd.Peer{ID: "n2", NodeID: second.Member, Address: second.Address, Suffrage: etcd.SuffrageVoter})
	return spec, id, policy, peers
}

func TestReceivedTSOPolicyChecksProvisionedKey(t *testing.T) {
	spec, id, policy, peers := activatedTSOFixture(t)
	for _, changed := range []bool{false, true} {
		if changed {
			policy.Configuration.Members[0].PublicKeyDigest[0] ^= 1
		}
		// Give both images the same policy so only provisioning can detect a changed key.
		local, _ := tsoPolicyImage(t, policy, 7)
		_, image := tsoPolicyImage(t, policy, 10)
		err := spec.validateActivationImage(peers, etcd.SnapshotCut{Index: 10, Term: 2}, bytes.NewReader(image), id, local, nil)
		if changed {
			require.ErrorIs(t, err, raftbootstrap.ErrInconsistent)
		} else {
			require.NoError(t, err)
		}
	}
}

func TestActivatedV1TSOConfiguration(t *testing.T) {
	spec, id, policy, peers := activatedTSOFixture(t)
	local, _ := tsoPolicyImage(t, policy, 7)
	check := func() error {
		_, image := tsoPolicyImage(t, policy, 10)
		return spec.validateActivationImage(peers, etcd.SnapshotCut{Index: 10, Term: 2}, bytes.NewReader(image), id, local, nil)
	}
	policy.LastConfigurationIndex, policy.Configuration.Index = 2, 2
	require.ErrorIs(t, check(), raftbootstrap.ErrInconsistent)
	_, rollback := tsoPolicyImage(t, policy, 10)
	backing, ok := local.(kv.TSODurableBacking)
	require.True(t, ok)
	state, err := kv.NewDurableTSOStateMachine(nil, backing)
	require.NoError(t, err)
	guard, err := kv.NewGuardedTSOStateMachine(state, id.Identity, nil)
	require.NoError(t, err)
	guard.SetSnapshotInspectionDirectory(spec.Dir)
	require.ErrorIs(t, guard.RestoreAt(10, bytes.NewReader(rollback)), raftbootstrap.ErrInconsistent)
	require.EqualValues(t, 3, guard.AppliedConfigurationIndex())
	policy.LastConfigurationIndex, policy.Configuration.Index = 9, 9
	policy.Configuration.State = raftbootstrap.ConfState{Voters: []uint64{peers[0].NodeID}, Learners: []uint64{peers[1].NodeID}}
	require.ErrorIs(t, check(), raftbootstrap.ErrInconsistent)
	peers[1].Suffrage = etcd.SuffrageLearner
	require.NoError(t, check())
}

func TestActivatedV1TSOUnexpectedPreparation(t *testing.T) {
	spec, id, policy, peers := activatedTSOFixture(t)
	local, _ := tsoPolicyImage(t, policy, 7)
	key := append([]byte("J/activation-prepared/"), id.Identity.Cluster[:]...)
	key = binary.BigEndian.AppendUint64(key, id.Identity.Group)
	_, image := tsoPolicyImage(t, policy, 10, func(ctx context.Context, rows store.RaftControlMetadataStore) error {
		return rows.StageRaftControlMetadata(ctx, key, []byte("BAP2"))
	})
	err := spec.validateActivationImage(peers, etcd.SnapshotCut{Index: 10, Term: 2}, bytes.NewReader(image), id, local, nil)
	require.ErrorIs(t, err, etcd.ErrWALIdentity)
	require.ErrorIs(t, err, kv.ErrBootstrapActivationPreparation)
}

func tsoPolicyImage(t *testing.T, policy raftbootstrap.PolicyRecord, cut uint64, stages ...kv.TSOControlStage) (store.MVCCStore, []byte) {
	t.Helper()
	st := store.NewMVCCStore()
	backing, ok := st.(kv.TSODurableBacking)
	require.True(t, ok)
	state, err := kv.NewDurableTSOStateMachine(nil, backing)
	require.NoError(t, err)
	require.NoError(t, state.ApplyConfigurationWithControl(t.Context(), policy.LastConfigurationIndex, nil))
	key, err := kv.BootstrapPolicyMetadataKey(policy.Identity)
	require.NoError(t, err)
	raw, err := raftbootstrap.MarshalPolicyRecord(policy)
	require.NoError(t, err)
	require.Nil(t, state.ApplyWithControl(t.Context(), cut, nil, func(ctx context.Context, rows store.RaftControlMetadataStore) error {
		for _, stage := range stages {
			if err := stage(ctx, rows); err != nil {
				return err
			}
		}
		return rows.StageRaftControlMetadata(ctx, key, raw)
	}))
	snap, err := state.Snapshot()
	require.NoError(t, err)
	var out bytes.Buffer
	_, err = snap.WriteTo(&out)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	return st, out.Bytes()
}

func TestActivatedV1TSOReceivedGuardedReceipt(t *testing.T) {
	for _, cut := range []uint64{9, 10} {
		t.Run(strconv.FormatUint(cut, 10), func(t *testing.T) {
			spec, id, policy, peers := activatedTSOFixture(t)
			source, initial := tsoPolicyImage(t, policy, 8)
			path := t.TempDir()
			local, err := store.NewPebbleStore(path)
			require.NoError(t, err)
			guard := func(st store.MVCCStore) *kv.GuardedTSOStateMachine {
				backing, ok := st.(kv.TSODurableBacking)
				require.True(t, ok)
				f, err := kv.NewDurableTSOStateMachine(nil, backing)
				require.NoError(t, err)
				g, err := kv.NewGuardedTSOStateMachine(f, id.Identity, nil)
				require.NoError(t, err)
				g.SetSnapshotInspectionDirectory(spec.Dir)
				return g
			}
			src, dst := guard(source), guard(local)
			require.NoError(t, dst.RestoreAt(8, bytes.NewReader(initial)))
			witness, err := policy.Witness()
			require.NoError(t, err)
			payload, err := kv.EncodeGuardedBootstrapCommand(raftbootstrap.GuardedCommand{Kind: raftbootstrap.ControlGuardedWatermark, Witness: witness, OperationID: raftbootstrap.OperationID{5}, Inner: kv.EncodeWatermarkAdvance(42)})
			require.NoError(t, err)
			apply := func(sm *kv.GuardedTSOStateMachine) any {
				sm.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(9, 2, 0, payload))
				defer sm.ClearApplyEntryIdentity()
				return sm.Apply(payload)
			}
			receipt, ok := apply(src).(raftbootstrap.GuardedReceipt)
			require.True(t, ok)
			require.Equal(t, raftbootstrap.GuardedReceiptApplied, receipt.Verdict)
			if cut == 10 {
				require.Nil(t, src.ApplyWithControl(t.Context(), cut, nil, nil))
			}
			image := func() []byte {
				snap, err := src.Snapshot()
				require.NoError(t, err)
				var body bytes.Buffer
				_, err = snap.WriteTo(&body)
				require.NoError(t, err)
				require.NoError(t, snap.Close())
				return body.Bytes()
			}
			healthy := image()
			key, err := raftbootstrap.ReceiptKey(receipt.Entry)
			require.NoError(t, err)
			corrupt := []byte("truncated")
			if cut == 9 {
				wrong := receipt
				wrong.Entry.Term = 3
				corrupt, err = raftbootstrap.EncodeGuardedReceipt(wrong)
				require.NoError(t, err)
			}
			backing, ok := source.(kv.TSODurableBacking)
			require.True(t, ok)
			require.NoError(t, backing.ApplyRaftEntry(t.Context(), cut, func(ctx context.Context) error { return backing.StageRaftControlMetadata(ctx, key, corrupt) }))
			check := func(body []byte) error {
				return spec.validateActivationImage(peers, etcd.SnapshotCut{Index: cut, Term: 2}, bytes.NewReader(body), id, local, nil)
			}
			bad := image()
			require.ErrorIs(t, check(bad), kv.ErrTSODurableBacking)
			if cut == 10 {
				require.ErrorIs(t, dst.RestoreAt(cut, bytes.NewReader(bad)), kv.ErrTSODurableBacking)
			}
			require.Zero(t, dst.AllocationFloor())
			require.NoError(t, check(healthy))
			require.NoError(t, dst.RestoreAt(cut, bytes.NewReader(healthy)))
			require.NoError(t, local.Close())
			reopened, err := store.NewPebbleStore(path)
			require.NoError(t, err)
			defer func() { require.NoError(t, reopened.Close()) }()
			require.Equal(t, receipt, apply(guard(reopened)))
		})
	}
}
