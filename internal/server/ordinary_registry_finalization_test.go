package server

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/encryptionwiring"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestOrdinaryRestoreRegistryBeforeBump(t *testing.T) {
	for _, mode := range []string{"epoch", "collision", "matching"} {
		t.Run(mode, func(t *testing.T) {
			smallRestartWAL(t)
			t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
			f := newBootstrapRotationE2EFixture(t, true)
			index := f.manifest.CommitIndex + 10
			image := encryptedRestartImage(t, f, mode, index)
			writeInterruptedCut(t, f.dir, 1, index, f.manifest.Configuration.Index, image, mode == "collision")
			require.NoError(t, os.Remove(filepath.Join(f.dir, restartPending)))
			appendEncryptedRegistryTestTail(t, f, index)
			orphan := stageInterruptedRegistryInspection(t, f.dir, index)
			orphanInfo, err := os.Stat(orphan)
			require.NoError(t, err)
			t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "100000")
			before, err := os.ReadFile(f.sidecarPath)
			require.NoError(t, err)
			runtimes, err := restartEncrypted(t, f, false)
			defer closeRaftGroupRuntimes(runtimes)
			current, statErr := os.Stat(orphan)
			require.NoError(t, statErr)
			require.True(t, os.SameFile(orphanInfo, current))
			require.NoDirExists(t, filepath.Join(f.dir, ".received-registry-inspection"))
			require.NoFileExists(t, filepath.Join(f.dir, ".received-registry-inspection.owner"))
			if mode == "matching" {
				require.NoError(t, err)
				require.GreaterOrEqual(t, runtimes[0].Engine.Status().AppliedIndex, index+1)
				return
			}
			require.ErrorIs(t, err, encryption.ErrLocalEpochRollback)
			after, err := os.ReadFile(f.sidecarPath)
			require.NoError(t, err)
			require.Equal(t, sha256.Sum256(before), sha256.Sum256(after))
			st, err := store.NewPebbleStore(filepath.Join(f.dir, "fsm.db"))
			require.NoError(t, err)
			defer st.Close()
			marker, known, err := requireRestartType[raftengine.AppliedIndexReader](t, st).LastAppliedIndex()
			require.NoError(t, err)
			require.True(t, known)
			require.Less(t, marker, index, "neither selected image nor committed tail was applied")
		})
	}
}

func stageInterruptedRegistryInspection(t *testing.T, dir string, index uint64) string {
	t.Helper()
	cuts, err := wal.ValidSnapshotEntries(zap.NewNop(), filepath.Join(dir, "wal"))
	require.NoError(t, err)
	cut := cuts[len(cuts)-1]
	require.Equal(t, index, cut.GetIndex())
	name := func(term uint64) string {
		return filepath.Join(dir, "snap", fmt.Sprintf("%016x-%016x.snap", term, index))
	}
	chosen := name(cut.GetTerm())
	descriptor, err := snap.Read(zap.NewNop(), chosen)
	require.NoError(t, err)
	descriptor.Metadata.Term = proto.Uint64(cut.GetTerm() + 1)
	require.NoError(t, snap.New(zap.NewNop(), filepath.Join(dir, "snap")).SaveSnap(descriptor))
	require.NoError(t, os.Link(chosen, filepath.Join(dir, ".received-registry-inspection.owner")))
	require.NoError(t, os.Mkdir(filepath.Join(dir, ".received-registry-inspection"), 0700))
	return name(descriptor.Metadata.GetTerm())
}

func appendEncryptedRegistryTestTail(t *testing.T, f *bootstrapRotationE2EFixture, index uint64) {
	t.Helper()
	sc, err := encryption.ReadSidecar(f.sidecarPath)
	require.NoError(t, err)
	require.NotZero(t, sc.RaftEnvelopeCutoverIndex)
	keys := encryption.NewKeystore()
	require.NoError(t, encryption.HydrateKeystoreFromSidecar(keys, f.wrapper, sc))
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	raw, err := proto.Marshal(&pb.Request{Ts: 123, Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("encrypted-tail"), Value: []byte("committed")}}})
	require.NoError(t, err)
	var nonce [encryption.NonceSize]byte
	_, err = rand.Read(nonce[:])
	require.NoError(t, err)
	wrapped, err := encryption.WrapRaftPayload(cipher, sc.Active.Raft, nonce[:], raw)
	require.NoError(t, err)
	path := filepath.Join(f.dir, "wal")
	cuts, err := wal.ValidSnapshotEntries(zap.NewNop(), path)
	require.NoError(t, err)
	cut := cuts[len(cuts)-1]
	require.Equal(t, index, cut.GetIndex())
	w, err := wal.Open(zap.NewNop(), path, cut)
	require.NoError(t, err)
	defer func() { require.NoError(t, w.Close()) }()
	_, hard, _, err := w.ReadAll()
	require.NoError(t, err)
	hard.Commit = proto.Uint64(index + 1)
	require.NoError(t, w.Save(hard, []*raftpb.Entry{{Index: hard.Commit, Term: hard.Term, Type: raftpb.EntryNormal.Enum(), Data: append(binary.BigEndian.AppendUint64([]byte{1}, 1), wrapped...)}}))
	require.NoError(t, w.Sync())
}

func TestActivationProofUpgrade(t *testing.T) {
	for _, retained := range []bool{true, false} {
		name := "compacted"
		if retained {
			name = "retained"
		}
		t.Run(name, func(t *testing.T) {
			smallRestartWAL(t)
			t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
			f := newBootstrapRotationE2EFixture(t, true)
			if retained {
				t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "100000")
			}
			node := f.protected(t)
			cut := node.runtime.Engine.Status().AppliedIndex
			policy, err := kv.LoadAppliedBootstrapPolicy(t.Context(), node.runtime.Store, f.manifest.Identity, cut)
			require.NoError(t, err)
			if retained {
				require.Less(t, node.runtime.Engine.Status().LastSnapshotIndex, policy.ActivationIndex)
			} else {
				require.Eventually(t, func() bool { return node.runtime.Engine.Status().LastSnapshotIndex >= policy.ActivationIndex }, enablementE2EWait, bootstrapE2EWaitInterval)
			}
			node.close()
			path := filepath.Join(f.dir, "activation-committed-slot.v1")
			require.NoError(t, os.Remove(path))
			// The genuine independently configured signed command remains available.
			require.FileExists(t, filepath.Join(f.configDir, "activation.bin"))
			runtimes, err := restartEncrypted(t, f, false)
			require.NoError(t, err)
			defer closeRaftGroupRuntimes(runtimes)
			meta := requireRestartType[store.RaftControlMetadataStore](t, runtimes[0].Store)
			published, err := kv.ReadSlotPublication(t.Context(), meta, f.manifest.Identity)
			if retained && err != nil {
				require.ErrorIs(t, err, store.ErrKeyNotFound)
				require.FileExists(t, path)
			} else {
				require.NoError(t, err)
				require.Equal(t, policy.ActivationIndex, published.Proof.Receipt.Entry.Index)
			}
		})
	}
}

func TestLegacyEncryptedPreBumpRecovery(t *testing.T) {
	smallRestartWAL(t)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	for _, name := range []string{"ahead", "epoch", "cutover", "encrypted-tail", "duplicate-enable", "duplicate-enable-split", "stale-enable", "stale-enable-split", "stale-enable-rotate", "stale-enable-rotate-split", "encrypted-tail-split", "matching"} {
		t.Run(name, func(t *testing.T) {
			mode, split := strings.CutSuffix(name, "-split")
			f := newRotationFixture(t, true, strings.HasPrefix(mode, "stale-enable"))
			sc, err := encryption.ReadSidecar(f.sidecarPath)
			require.NoError(t, err)
			index := f.manifest.CommitIndex + 10
			image := encryptedRestartImage(t, f, mode, index)
			if mode == "cutover" {
				binary.BigEndian.PutUint64(image[18:26], sc.RaftEnvelopeCutoverIndex+1)
			}
			base := t.TempDir()
			dir := noderuntime.GroupDataDir(base, "n1", 1, false)
			require.NoError(t, os.MkdirAll(dir, 0700))
			tail := legacyEncryptedTail(t, mode, f, sc, index)
			writeLegacyRegistryImage(t, dir, index, f.config.Local.Member, image, tail, split)
			marker := index
			if mode == "ahead" {
				marker++
			}
			st, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"))
			require.NoError(t, err)
			require.NoError(t, requireRestartType[raftengine.AppliedIndexWriter](t, st).SetDurableAppliedIndex(marker))
			require.NoError(t, st.Close())
			before, err := os.ReadFile(f.sidecarPath)
			require.NoError(t, err)
			routes := distribution.NewEngine()
			routes.UpdateRoute(nil, nil, 1)
			tracker := kv.NewActiveTimestampTracker()
			defer tracker.Close()
			for range 2 {
				runtimes, _, _, err := buildShardGroupsWithEncryptionWiring(nil, "n1", base, []noderuntime.GroupSpec{f.group}, 1, false, false, noderuntime.BootstrapConfig{LegacyServers: []raftengine.Server{{ID: "n1", Address: f.group.Address}}}, enablementFactory(), nil, kv.NewHLC(), f.wrapper, encryption.NewKeystore(), f.sidecarPath, true, tracker, routes, nil)
				if successfulLegacyMode(mode) {
					require.NoError(t, err)
					checkLegacyReplay(t, mode, runtimes[0], f, index+uint64(len(tail)), sc.Keys["1"].LocalEpoch)
					closeRaftGroupRuntimes(runtimes)
					require.DirExists(t, filepath.Join(dir, "wal"))
					after, err := encryption.ReadSidecar(f.sidecarPath)
					require.NoError(t, err)
					require.Equal(t, sc.RaftEnvelopeCutoverIndex, after.RaftEnvelopeCutoverIndex)
					require.Equal(t, sc.Active.Raft, after.Active.Raft)
					continue
				}
				closeRaftGroupRuntimes(runtimes)
				switch mode {
				case "epoch", "encrypted-tail":
					require.ErrorIs(t, err, encryption.ErrLocalEpochRollback)
				case "ahead":
					require.ErrorContains(t, err, "exceeds recovered commit")
				case "cutover":
					require.ErrorIs(t, err, encryption.ErrEnvelopeCutoverDivergence)
				}
				after, err := os.ReadFile(f.sidecarPath)
				require.NoError(t, err)
				require.Equal(t, sha256.Sum256(before), sha256.Sum256(after))
				require.NoDirExists(t, filepath.Join(dir, "wal"))
				st, err := store.NewPebbleStore(filepath.Join(dir, "fsm.db"))
				require.NoError(t, err)
				got, known, err := requireRestartType[raftengine.AppliedIndexReader](t, st).LastAppliedIndex()
				require.NoError(t, err)
				require.True(t, known)
				require.Equal(t, marker, got)
				require.NoError(t, st.Close())
			}
		})
	}
}

func successfulLegacyMode(mode string) bool {
	return mode == "matching" || mode == "duplicate-enable" || strings.HasPrefix(mode, "stale-enable")
}

func checkLegacyReplay(t *testing.T, mode string, rt *clusterbootstrap.GroupRuntime, f *bootstrapRotationE2EFixture, commit uint64, epoch uint16) {
	t.Helper()
	require.GreaterOrEqual(t, rt.Engine.Status().AppliedIndex, commit)
	if !strings.HasPrefix(mode, "stale-enable") {
		return
	}
	sc, err := encryption.ReadSidecar(f.sidecarPath)
	require.NoError(t, err)
	require.GreaterOrEqual(t, sc.RaftAppliedIndex, commit)
	member := f.config.Local.Member
	reg, err := store.WriterRegistryFor(rt.Store)
	require.NoError(t, err)
	raw, present, err := reg.GetRegistryRow(encryption.RegistryKey(1, encryption.NodeID16(member)))
	require.NoError(t, err)
	require.True(t, present)
	row, err := encryption.DecodeRegistryValue(raw)
	require.NoError(t, err)
	require.Equal(t, member, row.FullNodeID)
	require.Equal(t, epoch, row.LastSeenLocalEpoch)
}

func writeLegacyRegistryImage(t *testing.T, dir string, index, member uint64, image []byte, tail []*raftpb.Entry, split bool) {
	t.Helper()
	raw := binary.BigEndian.AppendUint32([]byte("EKVR"), 1)
	appendMessage := func(m proto.Message) {
		b, err := proto.Marshal(m)
		require.NoError(t, err)
		raw = binary.BigEndian.AppendUint32(raw, uint32(len(b)))
		raw = append(raw, b...)
	}
	appendMessage(&raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(index + uint64(len(tail)))})
	body := image
	if split {
		copy(raw, "EKVM")
		body = nil
		require.NoError(t, os.WriteFile(filepath.Join(dir, "etcd-fsm-snapshot.bin"), image, 0600))
	}
	appendMessage(&raftpb.Snapshot{Data: body, Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(index), Term: proto.Uint64(2), ConfState: &raftpb.ConfState{Voters: []uint64{member}}}})
	name := "etcd-raft-state.bin"
	if split {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "etcd-raft-meta.bin"), raw, 0600))
		raw = binary.BigEndian.AppendUint32([]byte("EKVW"), 1)
		name = "etcd-raft-entries.bin"
	} else {
		raw = binary.BigEndian.AppendUint32(raw, uint32(len(tail)))
	}
	for _, e := range tail {
		appendMessage(e)
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), raw, 0600))
}

// Reconstruct the two durable cuts from the actual predecessor DB, committed
// WAL, signed cache and intent. No writer is running while installing the cut.
func TestActivationCertificateCrashWindows(t *testing.T) {
	for _, beforeApply := range []bool{true, false} {
		t.Run(fmt.Sprintf("before-apply-%t", beforeApply), func(t *testing.T) {
			smallRestartWAL(t)
			t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
			base, configs := t.TempDir(), t.TempDir()
			raw, cfg := enablementPeerConfig(t)
			group := noderuntime.GroupSpec{ID: 1, Address: cfg.Local.Address}
			dir := enablementLegacyCut(t, base, group)
			manifest := enablementSignedBaseline(t, dir, cfg, group)
			activation := enablementMigrateAndCertify(t, dir, cfg, manifest)
			raw.ActivationFile = filepath.Join(configs, "activation.bin")
			require.NoError(t, os.WriteFile(raw.ActivationFile, activation, 0600))
			config, err := json.Marshal(raw)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(configs, "group-1.json"), config, 0600))
			t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "100000")
			predecessor := filepath.Join(t.TempDir(), "prepared")
			db := filepath.Join(dir, "fsm.db")
			if beforeApply {
				require.NoError(t, os.CopyFS(predecessor, os.DirFS(db)))
			}
			intentPath := filepath.Join(dir, raftbootstrap.IntentFile)
			initial, err := os.ReadFile(intentPath)
			require.NoError(t, err)
			node := enablementStartProtected(t, base, configs, group)
			pol, err := kv.LoadAppliedBootstrapPolicy(t.Context(), node.runtime.Store, manifest.Identity, node.runtime.Engine.Status().AppliedIndex)
			require.NoError(t, err)
			require.Less(t, node.runtime.Engine.Status().LastSnapshotIndex, pol.ActivationIndex)
			node.close()
			cachePath := filepath.Join(dir, "activation-committed-slot.v1")
			cache, err := os.ReadFile(cachePath)
			require.NoError(t, err)
			if beforeApply {
				require.NoError(t, os.Rename(db, filepath.Join(t.TempDir(), "applied")))
				require.NoError(t, os.Rename(predecessor, db))
				st, err := store.NewPebbleStore(db)
				require.NoError(t, err)
				key, err := kv.BootstrapPolicyMetadataKey(manifest.Identity)
				require.NoError(t, err)
				_, err = requireRestartType[store.RaftControlMetadataStore](t, st).ReadRaftControlMetadata(t.Context(), key)
				require.ErrorIs(t, err, store.ErrKeyNotFound)
				require.NoError(t, st.Close())
			}
			require.NoError(t, os.WriteFile(intentPath, initial, 0600))
			var original raftbootstrap.ActivationReceipt
			for attempt := range 2 {
				reopened := enablementStartProtected(t, base, configs, group)
				func() {
					defer reopened.close()
					files := raftbootstrap.NewStore(dir)
					intent, present, err := files.LoadIntent()
					require.NoError(t, err)
					require.True(t, present)
					require.Equal(t, raftbootstrap.Floor{ActivationIndex: pol.ActivationIndex, Generation: pol.Generation}, intent.Floor)
					var slot struct{ Entry raftbootstrap.EntryIdentity }
					require.NoError(t, json.Unmarshal(cache, &slot))
					key, err := raftbootstrap.ReceiptKey(slot.Entry)
					require.NoError(t, err)
					raw, err := requireRestartType[store.RaftControlMetadataStore](t, reopened.runtime.Store).ReadRaftControlMetadata(t.Context(), key)
					require.NoError(t, err)
					r, err := raftbootstrap.ParseActivationReceipt(raw)
					require.NoError(t, err)
					require.Equal(t, slot.Entry, r.Entry)
					require.Equal(t, raftbootstrap.ActivationReceiptApplied, r.Verdict)
					if attempt == 0 {
						original = r
					} else {
						require.Equal(t, original, r)
					}
					current, err := os.ReadFile(cachePath)
					require.NoError(t, err)
					require.Equal(t, cache, current)
				}()
			}
		})
	}
}

func legacyEncryptedTail(t *testing.T, mode string, f *bootstrapRotationE2EFixture, sc *encryption.Sidecar, index uint64) []*raftpb.Entry {
	t.Helper()
	var tail []*raftpb.Entry
	if strings.HasPrefix(mode, "stale-enable") {
		require.True(t, sc.StorageEnvelopeActive)
		require.EqualValues(t, 2, sc.Active.Raft)
		require.Zero(t, sc.RaftEnvelopeCutoverIndex)
		r := fsmwire.RotationPayload{SubTag: fsmwire.RotateSubEnableRaftEnvelope, Purpose: fsmwire.PurposeRaft, DEKID: 1, ProposerRegistration: fsmwire.RegistrationPayload{FullNodeID: f.config.Local.Member, DEKID: 1, LocalEpoch: sc.Keys["1"].LocalEpoch + 1}}
		data := append(binary.BigEndian.AppendUint64([]byte{1}, 1), fsmwire.OpRotation)
		tail = append(tail, &raftpb.Entry{Term: proto.Uint64(2), Index: proto.Uint64(index + 1), Type: raftpb.EntryNormal.Enum(), Data: append(data, fsmwire.EncodeRotation(r)...)})
		if mode == "stale-enable-rotate" {
			wrapped, err := encryptionwiring.WrapFreshStartupDEK(f.wrapper)
			require.NoError(t, err)
			r := fsmwire.RotationPayload{SubTag: fsmwire.RotateSubRotateDEK, Purpose: fsmwire.PurposeRaft, DEKID: 3, Wrapped: wrapped, ProposerRegistration: fsmwire.RegistrationPayload{FullNodeID: f.config.Local.Member, DEKID: 3, LocalEpoch: 1}}
			data := append(binary.BigEndian.AppendUint64([]byte{1}, 2), fsmwire.OpRotation)
			tail = append(tail, &raftpb.Entry{Term: proto.Uint64(2), Index: proto.Uint64(index + 2), Type: raftpb.EntryNormal.Enum(), Data: append(data, fsmwire.EncodeRotation(r)...)})
			sc.RaftAppliedIndex, sc.Active.Raft = index+2, 3
			sc.Keys["3"] = encryption.SidecarKey{Purpose: encryption.SidecarPurposeRaft, Wrapped: wrapped, LocalEpoch: 1}
			require.NoError(t, encryption.WriteSidecar(f.sidecarPath, sc))
		}
		return tail
	}
	if mode == "encrypted-tail" || mode == "duplicate-enable" {
		raw := fsmwire.EncodeRegistration(fsmwire.RegistrationPayload{FullNodeID: f.config.Local.Member, DEKID: sc.Active.Storage, LocalEpoch: sc.Keys[fmt.Sprint(sc.Active.Storage)].LocalEpoch + 1})
		op := fsmwire.OpRegistration
		if mode == "duplicate-enable" {
			op = fsmwire.OpRotation
			raw = fsmwire.EncodeRotation(fsmwire.RotationPayload{SubTag: fsmwire.RotateSubEnableRaftEnvelope, Purpose: fsmwire.PurposeRaft, DEKID: sc.Active.Raft, ProposerRegistration: fsmwire.RegistrationPayload{FullNodeID: f.config.Local.Member, DEKID: sc.Active.Raft, LocalEpoch: sc.Keys[fmt.Sprint(sc.Active.Raft)].LocalEpoch + 1}})
		}
		keys := encryption.NewKeystore()
		require.NoError(t, encryption.HydrateKeystoreFromSidecar(keys, f.wrapper, sc))
		c, err := encryption.NewCipher(keys)
		require.NoError(t, err)
		var nonce [encryption.NonceSize]byte
		_, err = rand.Read(nonce[:])
		require.NoError(t, err)
		wrapped, err := encryption.WrapRaftPayload(c, sc.Active.Raft, nonce[:], append([]byte{op}, raw...))
		require.NoError(t, err)
		tail = append(tail, &raftpb.Entry{Term: proto.Uint64(2), Index: proto.Uint64(index + 1), Type: raftpb.EntryNormal.Enum(), Data: append(binary.BigEndian.AppendUint64([]byte{1}, 1), wrapped...)})
	}
	return tail
}

func withPortableWAL(t *testing.T, dir string, action func(*wal.WAL, *raftpb.HardState)) {
	t.Helper()
	path := filepath.Join(dir, "wal")
	cuts, err := wal.ValidSnapshotEntries(zap.NewNop(), path)
	require.NoError(t, err)
	w, err := wal.Open(zap.NewNop(), path, cuts[len(cuts)-1])
	require.NoError(t, err)
	defer func() { require.NoError(t, w.Close()) }()
	_, hard, _, err := w.ReadAll()
	require.NoError(t, err)
	action(w, hard)
	require.NoError(t, w.Sync())
}

func TestPortableCommittedRewriteRefusesStartup(t *testing.T) {
	smallRestartWAL(t)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	f := newBootstrapRotationE2EFixture(t, true)
	n := f.protected(t)
	meta := requireRestartType[store.RaftControlMetadataStore](t, n.runtime.Store)
	var cmd raftbootstrap.ActivationCommand
	require.Eventually(t, func() bool {
		var err error
		cmd, err = kv.ReadSlotPublication(t.Context(), meta, f.manifest.Identity)
		return err == nil && n.runtime.Engine.Status().LastSnapshotIndex > cmd.Proof.Receipt.Entry.Index
	}, enablementE2EWait, bootstrapE2EWaitInterval)
	n.close()
	require.FileExists(t, filepath.Join(f.dir, "activation-committed-slot.v1"))
	withPortableWAL(t, f.dir, func(w *wal.WAL, hard *raftpb.HardState) {
		slot := cmd.Proof.Receipt.Entry
		require.NoError(t, w.Save(hard, []*raftpb.Entry{{Index: proto.Uint64(slot.Index), Term: proto.Uint64(slot.Term), Type: raftpb.EntryNormal.Enum(), Data: []byte("conflict")}}))
	})
	for range 2 {
		nodes, err := restartEncrypted(t, f, false)
		closeRaftGroupRuntimes(nodes)
		require.Error(t, err)
	}
}

// Native WAL startup can materialize the suffix itself. Attribute allocations
// to the complete protected recovery callback, including its native state read.
func TestPortableRecoverySuffixAllocation(t *testing.T) {
	const child = "ELASTICKV_TEST_RECOVERY_ALLOCATIONS"
	if os.Getenv(child) == "" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPortableRecoverySuffixAllocation$", "-test.v")
		cmd.Env = append(os.Environ(), child+"=1", "GODEBUG=memprofilerate=1")
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
		for _, line := range strings.Split(string(output), "\n") {
			if strings.Contains(line, "recovery allocated") {
				t.Log(line)
			}
		}
		return
	}
	smallRestartWAL(t)
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	f := newBootstrapRotationE2EFixture(t, true)
	n := f.protected(t)
	meta := requireRestartType[store.RaftControlMetadataStore](t, n.runtime.Store)
	require.Eventually(t, func() bool {
		cmd, err := kv.ReadSlotPublication(t.Context(), meta, f.manifest.Identity)
		return err == nil && n.runtime.Engine.Status().LastSnapshotIndex > cmd.Proof.Receipt.Entry.Index
	}, enablementE2EWait, bootstrapE2EWaitInterval)
	n.close()
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "100000")
	measure := func() int64 {
		before := recoveredCallbackAllocations(t)
		nodes, err := restartEncrypted(t, f, false)
		require.NoError(t, err)
		closeRaftGroupRuntimes(nodes)
		delta := recoveredCallbackAllocations(t) - before
		require.Positive(t, delta)
		return delta
	}
	short := measure()
	withPortableWAL(t, f.dir, func(w *wal.WAL, hard *raftpb.HardState) {
		index := hard.GetCommit() + 1
		e := &raftpb.Entry{Index: proto.Uint64(index), Term: hard.Term, Type: raftpb.EntryNormal.Enum(), Data: bytes.Repeat([]byte{1}, 19<<20)}
		require.NoError(t, w.Save(hard, []*raftpb.Entry{e}))
		// Supersede the unrelated uncommitted entry while preserving its
		// physical WAL frame and the original certified activation slot.
		hard.Term = proto.Uint64(hard.GetTerm() + 1)
		hard.Vote = proto.Uint64(0)
		e.Term, e.Data = hard.Term, nil
		require.NoError(t, w.Save(hard, []*raftpb.Entry{e}))
	})
	names, err := filepath.Glob(filepath.Join(f.dir, "wal", "*.wal"))
	require.NoError(t, err)
	require.Greater(t, len(names), 1)
	long := measure()
	t.Logf("recovery allocated %d bytes before and %d bytes after a 19 MiB physical suffix", short, long)
	require.Less(t, long, short+4<<20)
}

func recoveredCallbackAllocations(t *testing.T) int64 {
	t.Helper()
	// Allocation profiles can lag by up to two garbage collection cycles.
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	require.True(t, ok)
	var allocated int64
	for i := range records[:n] {
		frames := runtime.CallersFrames(records[i].Stack())
		for {
			frame, more := frames.Next()
			if strings.HasSuffix(frame.Function, "etcd.(*Engine).withRecoveredState") {
				allocated += records[i].AllocBytes
				break
			}
			if !more {
				break
			}
		}
	}
	return allocated
}
