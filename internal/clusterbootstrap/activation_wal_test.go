package clusterbootstrap

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"math/big"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestActivationBackfillCommittedWindow(t *testing.T) {
	previous := wal.SegmentSizeBytes
	wal.SegmentSizeBytes = 1 << 20
	t.Cleanup(func() { wal.SegmentSizeBytes = previous })
	dir := filepath.Join(t.TempDir(), "wal")
	w, err := wal.Create(zap.NewNop(), dir, nil)
	require.NoError(t, err)
	defer w.Close()
	entry := func(index, term uint64, data []byte) *raftpb.Entry {
		return &raftpb.Entry{Index: proto.Uint64(index), Term: proto.Uint64(term), Type: raftpb.EntryNormal.Enum(), Data: data}
	}
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(1), Commit: proto.Uint64(1)}, []*raftpb.Entry{entry(1, 1, nil), entry(2, 1, []byte("uncommitted")), entry(3, 1, nil)}))
	final := entry(2, 2, []byte("replacement"))
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(2)}, []*raftpb.Entry{final}))
	lookup := func() {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		got, err := readCommittedActivation(dir, 2)
		require.NoError(t, err)
		runtime.ReadMemStats(&after)
		require.True(t, proto.Equal(got, final))
		allocated := after.TotalAlloc - before.TotalAlloc
		require.Less(t, allocated, uint64(4<<20))
		t.Logf("bytes allocated per lookup: %d", allocated)
	}
	lookup()
	// A frame larger than the decoder's budget would fail lookup if backfill
	// inspected the unrelated suffix. It also forces rotation with a small WAL.
	payload := bytes.Repeat([]byte{1}, 19<<20)
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(3)}, []*raftpb.Entry{entry(3, 2, payload)}))
	names, err := filepath.Glob(filepath.Join(dir, "*.wal"))
	require.NoError(t, err)
	require.Greater(t, len(names), 1)
	lookup()
}

func TestSlotContradictoryRecoveryEvidence(t *testing.T) {
	entry := raftbootstrap.EntryIdentity{Cluster: raftbootstrap.UUID{1}, Group: 1, Index: 10, Term: 4, Digest: raftbootstrap.Digest{2}}
	proof := &raftbootstrap.SlotProof{Receipt: raftbootstrap.ActivationReceipt{Entry: entry}}
	check := func(cached, retained raftbootstrap.EntryIdentity, hard, cut, term uint64) error {
		_, err := selectActivationSlot(entry.Index, hard, cut, term, cached, retained, proof)
		return err
	}
	require.NoError(t, check(entry, entry, 5, 11, 5))
	require.Error(t, check(entry, raftbootstrap.EntryIdentity{}, 5, 9, 2))
	conflict := entry
	conflict.Term++
	require.Error(t, check(entry, conflict, 5, 11, 5))
	conflict = entry
	conflict.Digest[0]++
	require.Error(t, check(entry, conflict, 5, 11, 5))
	require.Error(t, check(conflict, entry, 5, 11, 5))
	require.Error(t, check(entry, entry, 3, 9, 2))
	require.Error(t, check(entry, entry, 5, 11, 3))
	require.Error(t, check(entry, entry, 5, 10, 5))
	_, err := selectActivationSlot(10, 5, 11, 5, entry, raftbootstrap.EntryIdentity{}, nil)
	require.Error(t, err)
}

func TestLocalSlotCacheSignatureAndMemberBinding(t *testing.T) {
	config, intent, _ := bootstrapStartupFixture()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	config.Local.Key = sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	config.ClientTLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	spec := GroupBootstrapSpec{Dir: t.TempDir(), Config: config}
	id := etcd.WALIdentity{Identity: intent.Identity, NodeID: config.Local.Member, BaselineDigest: raftbootstrap.Digest{1}, PreparationDigest: raftbootstrap.Digest{2}}
	slot := raftbootstrap.EntryIdentity{Cluster: id.Identity.Cluster, Group: id.Identity.Group, Index: 10, Term: 2, Digest: raftbootstrap.Digest{3}}
	require.NoError(t, spec.certifyActivationSlot(id, slot))
	got, err := spec.loadActivationSlot(id)
	require.NoError(t, err)
	require.Equal(t, slot, got)
	path := filepath.Join(spec.Dir, activationSlotFile)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var cache activationSlotCertificate
	require.NoError(t, json.Unmarshal(raw, &cache))
	msg, err := activationSlotMessage(id, slot)
	require.NoError(t, err)
	_, wrong, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	for _, sig := range [][]byte{ed25519.Sign(wrong, msg), bytes.Clone(cache.Signature)} {
		if bytes.Equal(sig, cache.Signature) {
			sig[0] ^= 1
		}
		damaged, err := json.Marshal(activationSlotCertificate{Entry: slot, Signature: sig})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, damaged, 0600))
		_, err = spec.loadActivationSlot(id)
		require.ErrorIs(t, err, raftbootstrap.ErrInconsistent)
	}
}

func TestActivationWALCommitBoundaries(t *testing.T) {
	for _, mode := range []string{"superseded", "rewrite"} {
		t.Run(mode, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "wal")
			w, err := wal.Create(zap.NewNop(), dir, nil)
			require.NoError(t, err)
			commit := uint64(9)
			if mode == "rewrite" {
				commit = 10
			}
			entry := &raftpb.Entry{Index: proto.Uint64(10), Term: proto.Uint64(2), Data: []byte("original")}
			require.NoError(t, w.Save(&raftpb.HardState{Commit: proto.Uint64(commit), Term: proto.Uint64(2)}, []*raftpb.Entry{entry}))
			if mode == "superseded" {
				require.NoError(t, w.SaveSnapshot(&walpb.Snapshot{Index: proto.Uint64(20), Term: proto.Uint64(3), ConfState: &raftpb.ConfState{Voters: []uint64{1}}}))
				require.NoError(t, w.Save(&raftpb.HardState{Commit: proto.Uint64(20), Term: proto.Uint64(3)}, nil))
			} else {
				entry.Data = []byte("different")
				require.NoError(t, w.Save(&raftpb.HardState{Commit: proto.Uint64(10), Term: proto.Uint64(3)}, []*raftpb.Entry{entry}))
			}
			require.NoError(t, w.Close())
			got, err := readCommittedActivation(dir, 10)
			if mode == "rewrite" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Nil(t, got)
			}
		})
	}
}

func TestPortablePolicyGenerationRequiresCommittedReservation(t *testing.T) {
	cfg, intent, _ := bootstrapStartupFixture()
	intent.Baseline.Index = 1
	baseline := raftbootstrap.BaselineContext{Identity: intent.Identity, Minimum: intent.Minimum, Configuration: intent.Baseline}
	initial, err := raftbootstrap.InitialActivationPolicy(baseline, 10)
	require.NoError(t, err)
	prepared := kv.PreparedBootstrapActivation{Probe: raftbootstrap.BaselineProbe{BaselineContext: baseline}}
	p := initial
	p.Generation++
	witness, err := initial.Witness()
	require.NoError(t, err)
	candidate := raftbootstrap.Member{ID: 42, Address: "localhost:1042", PublicKeyDigest: raftbootstrap.Digest{42}}
	target := intent.Baseline
	target.Index++
	target.State.Learners = []uint64{candidate.ID}
	target.Members = append(target.Members, candidate)
	res := raftbootstrap.MembershipReservation{ID: raftbootstrap.ReservationID{ReserveIndex: 13, OperationID: raftbootstrap.OperationID{3}}, Expected: witness, Transition: raftbootstrap.TransitionAddLearner, Candidate: candidate, Target: target, EvidenceDigest: raftbootstrap.Digest{4}}
	p.Reservation = &res
	raw, err := raftbootstrap.MarshalPolicyRecord(p)
	require.NoError(t, err)
	cmd := raftbootstrap.GuardedCommand{Kind: raftbootstrap.ControlReserve, Witness: witness, OperationID: res.ID.OperationID, Inner: raw}
	payload, err := kv.EncodeGuardedBootstrapCommand(cmd)
	require.NoError(t, err)
	slot := raftbootstrap.EntryIdentity{Cluster: p.Identity.Cluster, Group: p.Identity.Group, Term: 7, Index: 13, Digest: raftengine.NewAppliedEntryIdentity(13, 7, 0, payload).Digest}
	receipt, err := raftbootstrap.EncodeGuardedReceipt(raftbootstrap.GuardedReceipt{Entry: slot, Kind: cmd.Kind, Verdict: raftbootstrap.GuardedReceiptApplied, OperationID: cmd.OperationID, Witness: witness})
	require.NoError(t, err)
	key, err := raftbootstrap.ReceiptKey(slot)
	require.NoError(t, err)
	rows := snapshotMetadata(func(k []byte) ([]byte, error) { require.Equal(t, key, k); return receipt, nil })
	spec := GroupBootstrapSpec{Dir: t.TempDir(), Config: cfg}
	w, err := wal.Create(zap.NewNop(), filepath.Join(spec.Dir, "wal"), nil)
	require.NoError(t, err)
	defer w.Close()
	e := &raftpb.Entry{Index: proto.Uint64(13), Term: proto.Uint64(7), Type: raftpb.EntryNormal.Enum(), Data: append(binary.BigEndian.AppendUint64([]byte{1}, 1), payload...)}
	require.NoError(t, w.Save(&raftpb.HardState{Commit: proto.Uint64(12), Term: proto.Uint64(7)}, []*raftpb.Entry{e}))
	cut := etcd.SnapshotCut{Index: 13}
	require.Error(t, spec.validateActivationPolicyGeneration(rows, prepared, p, cut, false))
	require.NoError(t, w.Save(&raftpb.HardState{Commit: proto.Uint64(13), Term: proto.Uint64(7)}, nil))
	require.NoError(t, w.Sync())
	require.NoError(t, spec.validateActivationPolicyGeneration(rows, prepared, p, cut, false))
}
