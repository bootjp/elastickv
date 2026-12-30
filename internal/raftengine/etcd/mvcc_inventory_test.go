package etcd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestMVCCInventorySnapshotVerificationCancellation(t *testing.T) {
	dir := t.TempDir()
	data := bytes.Repeat([]byte{'x'}, int(fsmSnapshotCRCReadBufferSize)+1)
	payloadDir := filepath.Join(dir, fsmSnapDirName)
	require.NoError(t, os.Mkdir(payloadDir, 0o700))
	crc, path := writeFSMFileForTest(t, payloadDir, 3, data)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cut := &inventoryPayloadCancelContext{Context: ctx, cancel: cancel}
	require.ErrorIs(t, verifyFSMSnapshotFileWithContext(cut, path, crc, true), context.Canceled)
	require.GreaterOrEqual(t, cut.reads, 2)

	// Go through the origin validator so losing the caller's context at
	// either forwarding step also fails this test.
	digest := sha256.Sum256(data)
	origin := externalRestoreOrigin{Version: 2, Index: 3, Term: 4, CRC32C: crc,
		Completed: true, PayloadSHA256: hex.EncodeToString(digest[:])}
	raw, err := json.Marshal(origin)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, externalRestoreOriginFile), raw, 0o600))
	snapshot := &raftpb.Snapshot{Metadata: testSnapshotMetadata(3, 4, []uint64{7}), Data: encodeSnapshotToken(3, crc)}
	_, err = validateInventoryOrigin(t.Context(), dir, snapshot)
	require.NoError(t, err)

	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	cut = &inventoryPayloadCancelContext{Context: ctx, cancel: cancel}
	_, err = validateInventoryOrigin(cut, dir, snapshot)
	require.ErrorIs(t, err, context.Canceled)
	require.GreaterOrEqual(t, cut.reads, 2)
}

func TestMVCCInventoryInlineSnapshotReadCancellation(t *testing.T) {
	dir := t.TempDir()
	data := bytes.Repeat([]byte{'x'}, 64<<10)
	snapshot := &raftpb.Snapshot{Metadata: testSnapshotMetadata(3, 1, []uint64{7}), Data: data}
	require.NoError(t, snap.New(zap.NewNop(), dir).SaveSnap(snapshot))
	path := snapPath(dir, 1, 3)
	got, err := readBaselineSnapshot(t.Context(), path)
	require.NoError(t, err)
	require.True(t, proto.Equal(got, snapshot))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cut := &inventoryPayloadCancelContext{Context: ctx, cancel: cancel}
	_, err = readBaselineSnapshot(cut, path)
	require.ErrorIs(t, err, context.Canceled)
	require.GreaterOrEqual(t, cut.reads, 2)
}

func TestMVCCInventoryRejectsWrongInlineSnapshotChecksum(t *testing.T) {
	snapshot := &raftpb.Snapshot{Metadata: testSnapshotMetadata(3, 1, []uint64{7}), Data: []byte("valid payload")}
	inner, err := proto.Marshal(snapshot)
	require.NoError(t, err)
	const wrong = uint32(1)
	require.NotEqual(t, wrong, crc32.Checksum(inner, crc32cTable))
	path := writePipelineRaftEnvelope(t, inner, wrong)
	_, err = readBaselineSnapshot(t.Context(), path)
	require.ErrorIs(t, err, snap.ErrCRCMismatch)
}

type inventoryPayloadCancelContext struct {
	context.Context
	cancel context.CancelFunc
	reads  int
}

func (c *inventoryPayloadCancelContext) Err() error {
	c.reads++
	if c.reads == 2 {
		c.cancel()
	}
	return c.Context.Err()
}

func TestMVCCInventoryWAL(t *testing.T) {
	for _, retained := range []bool{false, true} {
		o, _ := offlineBaselineFixture(t, retained)
		cacheDir := filepath.Join(o.DataDir, fsmSnapDirName)
		require.NoError(t, os.MkdirAll(cacheDir, 0o700))
		saveRestartDigest(cacheDir, [32]byte{1})
		require.FileExists(t, filepath.Join(cacheDir, restartHeaderFile))
		classified := false
		read := func(r io.Reader, index uint64, _ bool) (string, error) {
			classified = true
			require.Equal(t, uint64(3), index)
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, "FSM snapshot", string(data))
			return "fixture", nil
		}
		_, err := InspectOfflineMVCCWAL(t.Context(), o.DataDir, nil, read)
		require.Error(t, err)
		require.False(t, classified)
		result, err := InspectOfflineMVCCWAL(t.Context(), o.DataDir, o.Ownership, read)
		require.NoError(t, err)
		require.Equal(t, uint64(3), result.Commit)
		require.Equal(t, uint64(3), result.LastIndex)
		require.Equal(t, uint64(3), result.SnapshotIndex)
		require.Equal(t, uint64(4), result.SnapshotTerm)
		require.Equal(t, "fixture", result.SnapshotFormat)
		require.Len(t, result.BaseDigest, 64)
		require.Len(t, result.CommittedDigest, 64)
		require.Equal(t, []string{"7"}, result.Voters)
		if retained {
			require.Equal(t, uint64(1), result.ConfigurationIndex)
		} else {
			require.Zero(t, result.ConfigurationIndex, "a missing configuration epoch must not inherit the snapshot index")
		}
		require.NoError(t, os.WriteFile(filepath.Join(cacheDir, restartHeaderFile+".tmp-123"), nil, 0o600))
		_, err = InspectOfflineMVCCWAL(t.Context(), o.DataDir, o.Ownership, read)
		require.ErrorIs(t, err, ErrOfflineMVCCSnapshotPending)
	}
}

func TestMVCCInventoryJointMembershipJSON(t *testing.T) {
	wire, err := json.Marshal(OfflineMVCCWAL{Outgoing: inventoryIDs([]uint64{^uint64(0), 7}), LearnersNext: []string{"8"}, AutoLeave: true})
	require.NoError(t, err)
	var got struct {
		Outgoing     []string `json:"outgoing_voters"`
		LearnersNext []string `json:"learners_next"`
		AutoLeave    bool     `json:"auto_leave"`
	}
	require.NoError(t, json.Unmarshal(wire, &got))
	require.True(t, got.AutoLeave)
	require.Equal(t, []string{"7", "18446744073709551615"}, got.Outgoing)
	require.Equal(t, []string{"8"}, got.LearnersNext)
}

func TestMVCCInventoryBaseDigestBindsWALMetadata(t *testing.T) {
	base := &raftpb.Snapshot{}
	first, err := digestMVCCWALBase(t.Context(), t.TempDir(), []byte("first"), base)
	require.NoError(t, err)
	second, err := digestMVCCWALBase(t.Context(), t.TempDir(), []byte("second"), base)
	require.NoError(t, err)
	require.NotEqual(t, first, second)
}

func TestMVCCInventoryCommittedMembersOnly(t *testing.T) {
	image := newBaselineWALImage()
	image.hardState.Term = proto.Uint64(2)
	image.hardState.Commit = proto.Uint64(1)
	for i, id := range []uint64{7, 8} {
		data, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(id)})
		require.NoError(t, err)
		index := uint64(i + 1)
		image.entries[index] = &raftpb.Entry{Index: proto.Uint64(index), Term: proto.Uint64(2), Type: raftpb.EntryConfChange.Enum(), Data: data}
	}
	conf, idx, _, err := inventoryConfiguration(image, &raftpb.Snapshot{})
	require.NoError(t, err)
	require.Equal(t, uint64(1), idx)
	require.Equal(t, []uint64{7}, conf.GetVoters())
	image.hardState.Commit = proto.Uint64(2)
	conf, idx, _, err = inventoryConfiguration(image, &raftpb.Snapshot{})
	require.NoError(t, err)
	require.Equal(t, uint64(2), idx)
	require.ElementsMatch(t, []uint64{7, 8}, conf.GetVoters())
}

func TestMVCCInventoryReferencedSnapshot(t *testing.T) {
	o, _ := offlineBaselineFixture(t, true)
	dir := filepath.Join(o.DataDir, fsmSnapDirName)
	data := bytes.Repeat([]byte("snapshot row"), 4096)
	crc, err := writeFSMSnapshotFile(&recoveryProofSnapshot{data: data}, dir, 3)
	require.NoError(t, err)
	metadata := &raftpb.SnapshotMetadata{Index: proto.Uint64(3), Term: proto.Uint64(4), ConfState: &raftpb.ConfState{Voters: []uint64{7}}}
	require.NoError(t, snap.New(zap.NewNop(), filepath.Join(o.DataDir, snapDirName)).SaveSnap(&raftpb.Snapshot{
		Metadata: metadata,
		Data:     encodeSnapshotToken(3, crc),
	}))
	b, _, err := readMVCCWALRecoveryBoundary(t.Context(), o.DataDir)
	require.NoError(t, err)
	var classifiedExternal bool
	classify := func(r io.Reader, index uint64, external bool) (string, error) {
		classifiedExternal = external
		// Even when the classifier only needs the prefix, the boundary
		// must include all bytes of the referenced snapshot.
		require.Equal(t, uint64(3), index)
		prefix := make([]byte, 8)
		_, err := io.ReadFull(r, prefix)
		require.NoError(t, err)
		return string(prefix), nil
	}
	obs, err := InspectOfflineMVCCWAL(t.Context(), o.DataDir, o.Ownership, classify)
	require.NoError(t, err)
	require.Equal(t, "snapshot", obs.SnapshotFormat)
	require.False(t, classifiedExternal)
	require.Equal(t, hex.EncodeToString(b.BaseDigest[:]), obs.BaseDigest)
	walImage, err := readInventoryWAL(t.Context(), filepath.Join(o.DataDir, walDirName))
	require.NoError(t, err)
	rawMetadata, err := proto.MarshalOptions{Deterministic: true}.Marshal(metadata)
	require.NoError(t, err)
	expected := []byte("elastickv/mvcc/wal-base/v1\x00")
	for _, field := range [][]byte{walImage.metadata, rawMetadata} {
		expected = append(binary.BigEndian.AppendUint64(expected, uint64(len(field))), field...)
	}
	expected = append(expected, data...)
	wantBase := sha256.Sum256(expected)
	require.Equal(t, hex.EncodeToString(wantBase[:]), obs.BaseDigest)
	require.Equal(t, hex.EncodeToString(b.Committed[:]), obs.CommittedDigest)
	require.Equal(t, hex.EncodeToString(b.Physical[:]), obs.PhysicalDigest)
	// Keep the token and footer intact, damage a byte outside the prefix.
	path := fsmSnapPath(dir, 3)
	image, err := os.ReadFile(path)
	require.NoError(t, err)
	digest := sha256.Sum256(image[:len(image)-fsmFooterSize])
	origin := externalRestoreOrigin{Version: 2, Index: 3, Term: 4, CRC32C: crc, Completed: true, PayloadSHA256: hex.EncodeToString(digest[:])}
	for _, valid := range []bool{false, true} {
		marker := origin
		if !valid {
			marker.PayloadSHA256 = hex.EncodeToString(make([]byte, sha256.Size))
		}
		raw, err := json.Marshal(marker)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(o.DataDir, externalRestoreOriginFile), raw, 0o600))
		report, err := InspectOfflineMVCCWAL(t.Context(), o.DataDir, o.Ownership, classify)
		if valid {
			require.NoError(t, err)
			require.True(t, report.ExternalOrigin)
			require.True(t, classifiedExternal)
		} else {
			require.ErrorIs(t, err, ErrExternalSnapshotRestoreOrigin)
		}
	}
	pending := origin
	pending.Completed = false
	raw, err := json.Marshal(pending)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(o.DataDir, externalRestoreOriginFile), raw, 0o600))
	_, err = InspectOfflineMVCCWAL(t.Context(), o.DataDir, o.Ownership, classify)
	require.ErrorIs(t, err, ErrOfflineMVCCSnapshotPending)

	origin.Index = 2
	raw, err = json.Marshal(origin)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(o.DataDir, externalRestoreOriginFile), raw, 0o600))
	descendant, err := InspectOfflineMVCCWAL(t.Context(), o.DataDir, o.Ownership, classify)
	require.NoError(t, err)
	require.True(t, descendant.ExternalOrigin)
	require.False(t, classifiedExternal)
	require.NoError(t, os.Remove(filepath.Join(o.DataDir, externalRestoreOriginFile)))
	image[len(data)-1] ^= 1
	require.NoError(t, os.WriteFile(path, image, 0o600))
	_, err = InspectOfflineMVCCWAL(t.Context(), o.DataDir, o.Ownership, classify)
	require.Error(t, err)
}

func TestMVCCInventoryRejectsWALReplacementDuringClassification(t *testing.T) {
	o, _ := offlineBaselineFixture(t, true)
	walDir := filepath.Join(o.DataDir, walDirName)
	entries, err := os.ReadDir(walDir)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	walPath := filepath.Join(walDir, entries[0].Name())
	content, err := os.ReadFile(walPath)
	require.NoError(t, err)
	replacement := filepath.Join(t.TempDir(), "wal-copy")
	require.NoError(t, os.WriteFile(replacement, content, 0o600))

	_, err = InspectOfflineMVCCWAL(t.Context(), o.DataDir, o.Ownership, func(io.Reader, uint64, bool) (string, error) {
		require.NoError(t, os.Rename(replacement, walPath))
		return "fixture", nil
	})
	require.ErrorIs(t, err, ErrOfflineBaseline)
}

func TestMVCCInventoryRejectsMalformedPersistedPeers(t *testing.T) {
	opts, _ := offlineBaselineFixture(t, true)
	classify := func(io.Reader, uint64, bool) (string, error) { return "fixture", nil }
	_, err := InspectOfflineMVCCWAL(t.Context(), opts.DataDir, opts.Ownership, classify)
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(peersFilePath(opts.DataDir), []byte("malformed peers"), 0o600))
	report, err := InspectOfflineMVCCWAL(t.Context(), opts.DataDir, opts.Ownership, classify)
	require.Error(t, err)
	require.Nil(t, report)
}

func TestMVCCInventoryValidatesMatchingPeerCache(t *testing.T) {
	opts, _ := offlineBaselineFixture(t, true)
	classify := func(io.Reader, uint64, bool) (string, error) { return "fixture", nil }
	original, err := InspectOfflineMVCCWAL(t.Context(), opts.DataDir, opts.Ownership, classify)
	require.NoError(t, err)
	require.Equal(t, []string{"7"}, original.Voters)
	require.NotZero(t, original.SnapshotIndex)

	voter := Peer{NodeID: 7, ID: "n7", Address: "127.0.0.1:17007", Suffrage: SuffrageVoter}
	require.NoError(t, savePersistedPeers(opts.DataDir, original.SnapshotIndex, []Peer{voter}))
	matching, err := InspectOfflineMVCCWAL(t.Context(), opts.DataDir, opts.Ownership, classify)
	require.NoError(t, err)
	require.Equal(t, original, matching)

	voter.NodeID, voter.ID = 8, "n8"
	require.NoError(t, savePersistedPeers(opts.DataDir, original.SnapshotIndex, []Peer{voter}))
	report, err := InspectOfflineMVCCWAL(t.Context(), opts.DataDir, opts.Ownership, classify)
	require.ErrorIs(t, err, errClusterMismatch)
	require.Nil(t, report)
}

func TestMVCCInventoryBaselineJournalPublication(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "group")
	require.NoError(t, os.Mkdir(dir, 0o700))
	stage := dir + ".baseline-" + strings.Repeat("a", 32)
	check := func(wantPending, wantBound bool) {
		t.Helper()
		pending, bound, err := InspectOfflineMVCCBaselineJournals(dir)
		require.NoError(t, err)
		require.Equal(t, wantPending, pending)
		require.Equal(t, wantBound, bound)
	}
	require.NoError(t, os.Mkdir(dir+".baseline-not-an-operation", 0o700))
	check(false, false)
	require.NoError(t, os.Mkdir(stage, 0o700))
	check(true, false)
	require.NoError(t, writeBaselineJournal(stage, baselineMigrationJournal{phase: baselinePrepared}))
	check(true, false)
	require.NoError(t, writeBaselineJournal(stage, baselineMigrationJournal{phase: baselineBound}))
	check(true, false)

	record := baselineMigrationJournal{
		phase: baselineBound, manifest: raftbootstrap.Digest{1}, source: raftbootstrap.Digest{2},
		backup: raftbootstrap.Digest{3}, newWAL: raftbootstrap.Digest{4}, preparedAux: raftbootstrap.Digest{5},
		preparedData: raftbootstrap.Digest{6}, transformation: raftbootstrap.Digest{7},
	}
	require.NoError(t, writeBaselineJournal(stage, record))
	check(false, true)
	path := filepath.Join(stage, "journal")
	alias := filepath.Join(filepath.Dir(dir), "alias")
	require.NoError(t, os.Link(path, alias))
	check(true, false)
	require.NoError(t, os.Remove(alias))
	check(false, true)
	require.NoError(t, os.WriteFile(path, make([]byte, baselineJournalSize+1), 0o600))
	check(true, false)
}

func TestMVCCInventoryRejectsDuplicatePeerCache(t *testing.T) {
	dir := t.TempDir()
	voter := Peer{NodeID: 7, ID: "voter", Address: "127.0.0.1:17007", Suffrage: SuffrageVoter}
	learner := Peer{NodeID: 8, ID: "learner", Address: "127.0.0.1:17008", Suffrage: SuffrageLearner}
	require.NoError(t, savePersistedPeers(dir, 4, []Peer{voter, learner}))
	cache, exists, err := readInventoryPeerCache(dir)
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, []Peer{voter, learner}, cache.Peers)
	for _, tc := range []struct {
		name string
		peer Peer
	}{
		{name: "identical learner", peer: learner},
		{name: "logical ID", peer: Peer{NodeID: 9, ID: learner.ID, Address: "127.0.0.1:17009", Suffrage: SuffrageLearner}},
		{name: "numeric ID", peer: Peer{NodeID: learner.NodeID, ID: "other learner", Address: "127.0.0.1:17009", Suffrage: SuffrageLearner}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, savePersistedPeers(dir, 4, []Peer{voter, learner, tc.peer}))
			_, _, err := readInventoryPeerCache(dir)
			require.ErrorIs(t, err, errClusterMismatch)
			require.NotContains(t, err.Error(), learner.ID)
		})
	}
}

func TestMVCCInventoryRejectsPeerCacheAheadOfCommit(t *testing.T) {
	for _, withSnapshot := range []bool{false, true} {
		t.Run(fmt.Sprintf("snapshot=%t", withSnapshot), func(t *testing.T) {
			opts, _ := offlineBaselineFixture(t, withSnapshot)
			classify := func(io.Reader, uint64, bool) (string, error) { return "fixture", nil }
			original, err := InspectOfflineMVCCWAL(t.Context(), opts.DataDir, opts.Ownership, classify)
			require.NoError(t, err)
			voter := Peer{NodeID: 7, ID: "n7", Address: "127.0.0.1:17007", Suffrage: SuffrageVoter}
			require.NoError(t, savePersistedPeers(opts.DataDir, original.Commit+1, []Peer{voter}))
			report, err := InspectOfflineMVCCWAL(t.Context(), opts.DataDir, opts.Ownership, classify)
			require.ErrorIs(t, err, errClusterMismatch)
			require.Nil(t, report)
		})
	}
}

func TestMVCCInventoryRejectsAddressDriftBeyondLocalPeer(t *testing.T) {
	wal := []Peer{
		{NodeID: 7, ID: "n7", Address: "127.0.0.1:7007", Suffrage: SuffrageVoter},
		{NodeID: 8, ID: "n8", Address: "127.0.0.1:7008", Suffrage: SuffrageVoter},
	}
	cache := slices.Clone(wal)
	cache[0].Address = "127.0.0.1:17007"
	local := OpenConfig{NodeID: 7, LocalID: "n7", LocalAddress: cache[0].Address}
	resolved, err := snapshotPeersWithLocalAddress(&local, wal)
	require.NoError(t, err)
	require.True(t, sameWALSnapshotPeerInventory(&local, cache, resolved))
	require.True(t, matchingInventoryPeers(cache, wal))

	cache[1].Address = "127.0.0.1:17008"
	for _, peer := range cache {
		cfg := OpenConfig{NodeID: peer.NodeID, LocalID: peer.ID, LocalAddress: peer.Address}
		resolved, err := snapshotPeersWithLocalAddress(&cfg, wal)
		require.NoError(t, err)
		require.False(t, sameWALSnapshotPeerInventory(&cfg, cache, resolved))
	}
	require.False(t, matchingInventoryPeers(cache, wal))
}

func TestMVCCInventoryComparesWALSnapshotPeerIdentities(t *testing.T) {
	opts, _ := offlineBaselineFixture(t, true)
	require.NoError(t, opts.Ownership.Close())
	dir := opts.DataDir
	logger := zap.NewNop()
	walDir := filepath.Join(dir, walDirName)
	snapshot, err := loadPersistedSnapshot(logger, walDir, snap.New(logger, filepath.Join(dir, snapDirName)))
	require.NoError(t, err)
	marker := raftSnapshotMarker(&snapshot)
	w, err := wal.Open(logger, walDir, marker)
	require.NoError(t, err)
	_, _, _, err = w.ReadAll()
	require.NoError(t, err)
	voter := Peer{NodeID: 7, ID: "n7", Address: "127.0.0.1:7007", Suffrage: SuffrageVoter}
	require.NoError(t, addWALSnapshotPeers(marker, &snapshot, []Peer{voter}))
	require.NoError(t, w.SaveSnapshot(marker))
	require.NoError(t, w.Close())

	owner, err := AcquireOfflineMVCCInventoryOwnership(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	classify := func(io.Reader, uint64, bool) (string, error) { return "fixture", nil }
	cut := snapshot.GetMetadata().GetIndex()
	voter.Address = "127.0.0.1:17007"
	require.NoError(t, savePersistedPeers(dir, cut, []Peer{voter}))
	matching, err := InspectOfflineMVCCWAL(t.Context(), dir, owner, classify)
	require.NoError(t, err)
	require.Equal(t, []string{"7"}, matching.Voters)

	voter.ID = "different logical peer"
	require.NoError(t, savePersistedPeers(dir, cut, []Peer{voter}))
	report, err := InspectOfflineMVCCWAL(t.Context(), dir, owner, classify)
	require.ErrorIs(t, err, errClusterMismatch)
	require.NotContains(t, err.Error(), voter.ID)
	require.Nil(t, report)
}

func TestMVCCInventorySnapshotMarker(t *testing.T) {
	for _, name := range []string{"zero term", "future term", "retained log term", "route fence", "different valid route fence"} {
		t.Run(name, func(t *testing.T) {
			o, _ := offlineBaselineFixture(t, true)
			image, err := readActiveMVCCWAL(filepath.Join(o.DataDir, walDirName), "")
			require.NoError(t, err)
			snapshot, err := selectBaselineSnapshot(o.DataDir, image)
			require.NoError(t, err)
			base, err := digestMVCCWALBase(t.Context(), o.DataDir, image.metadata, snapshot)
			require.NoError(t, err)
			marker := image.snapshots[len(image.snapshots)-1]
			meta := snapshot.GetMetadata()
			require.Equal(t, marker.GetIndex(), meta.GetIndex())
			switch name {
			case "zero term":
				meta.Term, marker.Term = proto.Uint64(0), proto.Uint64(0)
			case "future term":
				image.hardState.Term = proto.Uint64(meta.GetTerm() - 1)
			case "retained log term":
				meta.Term, marker.Term = proto.Uint64(5), proto.Uint64(5)
			case "route fence":
				tag := protowire.AppendTag(nil, snapshotAddressUpdatesTag, protowire.BytesType)
				meta.ProtoReflect().SetUnknown(protowire.AppendBytes(tag, make([]byte, snapshotAddressUpdateBytes)))
			case "different valid route fence":
				rewriteSnapshotAddressUpdates(meta, snapshotAddressUpdates{7: {index: 2, term: 3}})
				updates, err := readSnapshotAddressUpdates(meta)
				require.NoError(t, err)
				require.Len(t, updates, 1)
			}
			_, err = inspectWALGeneration(t.Context(), image, snapshot, base)
			require.Error(t, err)
		})
	}
}

func TestMVCCInventoryLatestMarkerEvidence(t *testing.T) {
	for _, tc := range []string{"payload", "malformed peers", "latest membership"} {
		t.Run(tc, func(t *testing.T) {
			o, _ := offlineBaselineFixture(t, true)
			image, err := readActiveMVCCWAL(filepath.Join(o.DataDir, walDirName), "")
			require.NoError(t, err)
			snapshot, err := selectBaselineSnapshot(o.DataDir, image)
			require.NoError(t, err)
			marker := proto.CloneOf(image.snapshots[len(image.snapshots)-1])
			image.snapshots = append(image.snapshots, marker)
			if tc == "latest membership" {
				marker.ConfState = &raftpb.ConfState{Voters: []uint64{9}}
			} else {
				peers := []Peer{{NodeID: 7, ID: "n7", Address: "127.0.0.1:7007", Suffrage: SuffrageVoter}}
				require.NoError(t, addWALSnapshotPeers(marker, snapshot, peers))
				_, err = inspectWALGeneration(t.Context(), image, snapshot, [32]byte{})
				require.NoError(t, err)
				if tc == "payload" {
					snapshot.Data = []byte("different payload at the same index")
				} else {
					require.NoError(t, addWALSnapshotPeers(marker, snapshot, peers))
				}
			}
			_, err = inspectWALGeneration(t.Context(), image, snapshot, [32]byte{})
			require.Error(t, err)
		})
	}
}

func TestMVCCInventorySnapshotSelectionOrder(t *testing.T) {
	for _, tc := range []struct {
		name           string
		term           uint64
		marked, reject bool
	}{
		{"older snapshot", 3, true, false},
		{"unmarked snapshot", 5, false, false},
		{"conflicting order", 5, true, true},
		{"zero term", 0, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, _ := offlineBaselineFixture(t, true)
			image, err := readActiveMVCCWAL(filepath.Join(o.DataDir, walDirName), "")
			require.NoError(t, err)
			older := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
				Index: proto.Uint64(2), Term: proto.Uint64(tc.term), ConfState: &raftpb.ConfState{Voters: []uint64{7}},
			}, Data: []byte("older")}
			require.NoError(t, snap.New(zap.NewNop(), filepath.Join(o.DataDir, snapDirName)).SaveSnap(older))
			if tc.marked {
				image.snapshots = append(image.snapshots, raftSnapshotMarker(older))
			}
			// The preexisting bootstrap reader continues selecting the largest index.
			baseline, err := selectBaselineSnapshot(o.DataDir, image)
			require.NoError(t, err)
			require.Equal(t, uint64(3), baseline.GetMetadata().GetIndex())
			selected, err := selectInventorySnapshot(t.Context(), o.DataDir, image)
			if tc.reject {
				require.Error(t, err)
				require.Nil(t, selected)
				return
			}
			require.NoError(t, err)
			require.True(t, proto.Equal(baseline, selected))
		})
	}
}

func TestMVCCInventoryUnknownTransition(t *testing.T) {
	image := newBaselineWALImage()
	image.hardState.Commit = proto.Uint64(1)
	data, err := proto.Marshal(&raftpb.ConfChangeV2{
		Transition: raftpb.ConfChangeTransition(99).Enum(),
		Context:    []byte("private membership context"),
	})
	require.NoError(t, err)
	image.entries[1] = &raftpb.Entry{Index: proto.Uint64(1), Term: proto.Uint64(1), Type: raftpb.EntryConfChangeV2.Enum(), Data: data}
	_, _, _, err = inventoryConfiguration(image, &raftpb.Snapshot{})
	require.ErrorContains(t, err, "unknown configuration transition")
	require.NotContains(t, err.Error(), "private membership context")
}

func TestMVCCInventorySnapshotWithCommittedChange(t *testing.T) {
	for _, tc := range []struct {
		name               string
		retained, conflict bool
	}{
		{"consistent", true, false},
		{"received with partial prefix", true, false},
		{"contradictory", true, true},
		{"compacted", false, false},
		{"duplicate compacted voter", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, _ := offlineBaselineFixture(t, tc.retained)
			image, err := readActiveMVCCWAL(filepath.Join(o.DataDir, walDirName), "")
			require.NoError(t, err)
			snapshot, err := selectBaselineSnapshot(o.DataDir, image)
			require.NoError(t, err)
			if tc.name == "received with partial prefix" {
				delete(image.entries, 2)
				delete(image.entries, 3)
				image.entryIndexes = []uint64{1}
				_, index, _, err := inventoryConfiguration(image, snapshot)
				require.NoError(t, err)
				require.Zero(t, index)
			}
			if tc.conflict {
				voters := []uint64{9}
				if !tc.retained {
					voters = []uint64{7, 7}
				}
				snapshot.Metadata.ConfState.Voters = voters
				image.snapshots[len(image.snapshots)-1].ConfState.Voters = voters
			}
			data, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(8)})
			require.NoError(t, err)
			image.entries[4] = &raftpb.Entry{Index: proto.Uint64(4), Term: proto.Uint64(4), Type: raftpb.EntryConfChange.Enum(), Data: data}
			image.hardState.Commit = proto.Uint64(4)
			report, err := inspectWALGeneration(t.Context(), image, snapshot, [32]byte{})
			if tc.conflict {
				require.Error(t, err)
				require.Nil(t, report)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []string{"7", "8"}, report.Voters)
			require.Equal(t, uint64(4), report.ConfigurationIndex)
		})
	}
}

func TestMVCCInventoryDerivesSnapshotEpochFromCompactedWAL(t *testing.T) {
	image := newBaselineWALImage()
	image.hardState.Commit = proto.Uint64(7)
	change, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(7)})
	require.NoError(t, err)
	image.entries[4] = &raftpb.Entry{Index: proto.Uint64(4), Term: proto.Uint64(2), Type: raftpb.EntryConfChange.Enum(), Data: change}
	image.entries[5] = &raftpb.Entry{Index: proto.Uint64(5), Term: proto.Uint64(2)}
	image.entries[6] = &raftpb.Entry{Index: proto.Uint64(6), Term: proto.Uint64(2)}
	tail, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(8)})
	require.NoError(t, err)
	image.entries[7] = &raftpb.Entry{Index: proto.Uint64(7), Term: proto.Uint64(2), Type: raftpb.EntryConfChange.Enum(), Data: tail}
	snapshot := &raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{
		Index: proto.Uint64(6), Term: proto.Uint64(2), ConfState: &raftpb.ConfState{Voters: []uint64{7}},
	}}
	membership, current, atCut, err := inventoryConfiguration(image, snapshot)
	require.NoError(t, err)
	require.Equal(t, uint64(4), atCut)
	require.Equal(t, uint64(7), current)
	require.Equal(t, []uint64{8}, membership.GetLearners())

	// A received snapshot with no matching entry at its own cut cannot
	// attribute an older local configuration change to its prefix.
	delete(image.entries, 6)
	_, current, atCut, err = inventoryConfiguration(image, snapshot)
	require.NoError(t, err)
	require.Zero(t, atCut)
	require.Equal(t, uint64(7), current)
}

func TestMVCCInventoryRetainedTerms(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second uint64
	}{
		{"regression within prefix", 4, 3},
		{"ahead of snapshot", 3, 5},
		{"ahead of HardState", 3, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, _ := offlineBaselineFixture(t, true)
			image, err := readActiveMVCCWAL(filepath.Join(o.DataDir, walDirName), "")
			require.NoError(t, err)
			snapshot, err := selectBaselineSnapshot(o.DataDir, image)
			require.NoError(t, err)
			image.entries[1].Term = proto.Uint64(tc.first)
			image.entries[2].Term = proto.Uint64(tc.second)
			report, err := inspectWALGeneration(t.Context(), image, snapshot, [32]byte{})
			require.Error(t, err)
			require.Nil(t, report)
		})
	}
}
