//go:build darwin || linux

package clusterbootstrap

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

const inventorySecret = "never-print-this-key"

func inventoryFixture(t *testing.T, applied uint64, format string) string {
	t.Helper()
	return inventoryFixtureWithPrefix(t, applied, format, true)
}

func inventoryFixtureWithPrefix(t *testing.T, applied uint64, format string, retained bool) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerLegacyFenced), 0o600))
	dbDir := filepath.Join(dir, BootstrapOfflineDataPath)
	st, err := store.NewPebbleStore(dbDir)
	require.NoError(t, err)
	require.NoError(t, testutil.RequireType[interface{ SetDurableAppliedIndex(uint64) error }](t, st).SetDurableAppliedIndex(applied))
	var body bytes.Buffer
	if format != "" {
		image, err := st.Snapshot()
		require.NoError(t, err)
		_, err = image.WriteTo(&body)
		require.NoError(t, err)
		require.NoError(t, image.Close())
		copy(body.Bytes(), format)
	}
	require.NoError(t, st.Close())
	require.NoError(t, os.WriteFile(filepath.Join(dbDir, "LOCK"), []byte("retain this lock file"), 0o600))
	inventoryFixtureWAL(t, dir, body.Bytes(), retained, nil, nil)
	return dir
}

func inventoryFixtureWAL(t *testing.T, dir string, data []byte, retained bool, metadata, tail []byte) {
	t.Helper()
	change, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(7)})
	require.NoError(t, err)
	w, err := wal.Create(zap.NewNop(), filepath.Join(dir, "wal"), metadata)
	require.NoError(t, err)
	entries := []*raftpb.Entry{
		{Index: proto.Uint64(1), Term: proto.Uint64(3), Type: raftpb.EntryConfChange.Enum(), Data: change},
		{Index: proto.Uint64(2), Term: proto.Uint64(3), Type: raftpb.EntryNormal.Enum(), Data: []byte(inventorySecret)},
	}
	index := uint64(2)
	if tail != nil {
		index++
		entries = append(entries, &raftpb.Entry{Index: proto.Uint64(index), Term: proto.Uint64(3), Type: raftpb.EntryNormal.Enum(), Data: tail})
	}
	if !retained {
		entries = nil
	}
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(3), Vote: proto.Uint64(7), Commit: proto.Uint64(index)}, entries))
	if len(data) > 0 {
		conf := &raftpb.ConfState{Voters: []uint64{7}}
		require.NoError(t, w.SaveSnapshot(&walpb.Snapshot{Index: proto.Uint64(index), Term: proto.Uint64(3), ConfState: conf}))
		path := filepath.Join(dir, "snap")
		require.NoError(t, os.Mkdir(path, 0o700))
		require.NoError(t, snap.New(zap.NewNop(), path).SaveSnap(&raftpb.Snapshot{
			Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(index), Term: proto.Uint64(3), ConfState: conf}, Data: data}))
	}
	require.NoError(t, w.Close())
}

type inventoryFile struct {
	info os.FileInfo
	sum  [sha256.Size]byte
}

func inventoryFiles(t *testing.T, dir string) map[string]inventoryFile {
	t.Helper()
	files := map[string]inventoryFile{}
	require.NoError(t, filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		require.NoError(t, err)
		info, err := entry.Info()
		require.NoError(t, err)
		file := inventoryFile{info: info}
		if info.Mode().IsRegular() {
			f, err := os.Open(path)
			require.NoError(t, err)
			h := sha256.New()
			_, err = io.Copy(h, f)
			require.NoError(t, err)
			require.NoError(t, f.Close())
			copy(file.sum[:], h.Sum(nil))
		}
		files[path] = file
		return nil
	}))
	return files
}

func inspectInventoryCopy(t *testing.T, dir string) MVCCInventory {
	t.Helper()
	before := inventoryFiles(t, dir)
	result := InspectStoppedMVCC(t.Context(), dir)
	after := inventoryFiles(t, dir)
	require.Len(t, after, len(before))
	for name, item := range before {
		require.Contains(t, after, name)
		got := after[name]
		require.True(t, os.SameFile(item.info, got.info), name)
		require.Equal(t, item.info.Mode(), got.info.Mode(), name)
		require.Equal(t, item.info.ModTime(), got.info.ModTime(), name)
		require.Equal(t, item.sum, got.sum, name)
	}
	encoded, err := json.Marshal(result)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), inventorySecret)
	require.NotContains(t, string(encoded), dir)
	return result
}

func TestMVCCInventoryStoppedCopy(t *testing.T) {
	for _, tc := range []struct {
		name, format, blocker string
		applied               uint64
	}{
		{"complete", "", "", 2},
		{"inline", "EKVPBBL2", "", 2},
		{"legacy valid outer checksum", "EKVPBBL1", "legacy_or_unknown_snapshot", 2},
		{"unknown valid outer checksum", "UNKNOWN!", "legacy_or_unknown_snapshot", 2},
		{"different snapshot cut", "EKVPBBL2", "snapshot_ahead_of_fsm", 1},
		{"ahead", "", "fsm_ahead_of_commit", 3},
		{"behind", "", "replay_required", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := inventoryFixture(t, tc.applied, tc.format)
			r := inspectInventoryCopy(t, dir)
			if tc.blocker != "" {
				require.Contains(t, r.Blockers, tc.blocker)
			} else {
				require.Empty(t, r.Blockers)
				require.NotNil(t, r.WAL)
				require.Equal(t, []string{"7"}, r.WAL.Voters)
				require.Equal(t, uint64(1), r.WAL.ConfigurationIndex)
				require.NotNil(t, r.FSM)
				require.Equal(t, r.WAL.Commit, r.FSM.AppliedIndex)
				require.Nil(t, r.FSM.Activation)
				require.Equal(t, r, inspectInventoryCopy(t, dir))
			}
			owner, err := etcd.AcquireOfflineBaselineOwnership(dir)
			require.NoError(t, err)
			require.NoError(t, owner.Close())
		})
	}
}

func TestMVCCInventoryRejectsIncompleteEvidence(t *testing.T) {
	for _, tc := range []struct{ path, blocker, pending string }{
		{".bootstrap-intent-123.tmp", "pending_publication", "bootstrap"},
		{"raft.db", "mixed_raft_engine", ""},
		{"etcd-raft-peers.bin.tmp-123", "pending_publication", "peer_metadata"},
		{"fsm.db/ELASTICKV-MVCC-BUILD", "pending_publication", "migration"},
		{"fsm.db/ELASTICKV-MVCC-FORMAT.tmp-pending", "pending_publication", "migration"},
		{"fsm.db-restore-backup-abc", "pending_publication", "restore"},
		{"fsm.db-learner-initial-abc", "pending_publication", "fsm_stage"},
		{".mvcc-received-wal", "pending_publication", "wal_or_snapshot"},
		{"mvcc-wal.prepare", "pending_publication", "wal_or_snapshot"},
		{"mvcc-wal.prepare.tmp-123", "pending_publication", "wal_or_snapshot"},
		{"mvcc-wal.commit.tmp-456", "pending_publication", "wal_or_snapshot"},
		{"mvcc-wal.commit", "verify_external_receipt", ""},
		{"mvcc-sender-cutover.v1", "verify_external_receipt", ""},
		{"mvcc-sender-cutover.v1.tmp-123", "pending_publication", "wal_or_snapshot"},
		{"fsm.db/ELASTICKV-RAFT-SNAPSHOT-GENERATION", "verify_external_receipt", ""},
		{"encryption/keys.json.tmp", "pending_publication", "encryption"},
		{"encryption/keys.json", "verify_encryption", ""},
		{"keys.json", "verify_encryption", ""},
		{"keys.json.tmp", "pending_publication", "encryption"},
		{"bootstrap-intent", "verify_protection", ""},
		{"bootstrap-policy", "verify_protection", ""},
		{"fsm.db/ELASTICKV-MVCC-PROTECTED-MIGRATION", "verify_protection", ""},
		{"fsm.db-startup-replay.json", "fsm_unverified", ""},
	} {
		t.Run(tc.path, func(t *testing.T) {
			dir := inventoryFixture(t, 2, "")
			path := filepath.Join(dir, tc.path)
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
			require.NoError(t, os.WriteFile(path, []byte(inventorySecret), 0o600))
			r := inspectInventoryCopy(t, dir)
			require.Contains(t, r.Blockers, tc.blocker)
			if tc.blocker == "mixed_raft_engine" {
				require.Nil(t, r.WAL)
				require.Nil(t, r.FSM)
				return
			}
			require.Equal(t, tc.path == "mvcc-wal.commit", r.Files.RecoveryReceipt)
			require.Equal(t, tc.path == "mvcc-sender-cutover.v1", r.Files.SenderCutover)
			require.Equal(t, tc.path == "fsm.db/ELASTICKV-RAFT-SNAPSHOT-GENERATION", r.Files.SnapshotGeneration)
			if tc.blocker == "pending_publication" {
				require.Equal(t, []string{tc.pending}, r.Files.Pending)
				require.Nil(t, r.WAL)
				require.Nil(t, r.FSM)
			}
		})
	}
}

func TestMVCCInventoryIgnoresUnpublishedWALPreallocation(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	before := inspectInventoryCopy(t, dir)
	require.Empty(t, before.Blockers)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "wal", "0.tmp"), nil, 0o600))
	require.Equal(t, before, inspectInventoryCopy(t, dir))
}

func TestMVCCInventoryRejectsDirectoriesAtWALScratchPaths(t *testing.T) {
	for _, name := range []string{"0.tmp", "1.tmp"} {
		t.Run(name, func(t *testing.T) {
			dir := inventoryFixture(t, 2, "")
			require.NoError(t, os.Mkdir(filepath.Join(dir, "wal", name), 0o700))
			report := inspectInventoryCopy(t, dir)
			require.Equal(t, []string{"directory_or_wal_unavailable"}, report.Blockers)
			require.Nil(t, report.WAL)
		})
	}
}

func TestMVCCInventoryKeepsCancellationInWALInspection(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	report := InspectStoppedMVCC(ctx, dir)
	require.Contains(t, report.Blockers, "invalid_raft_generation")
	require.Nil(t, report.WAL)
	require.Nil(t, report.FSM)
}

func TestMVCCInventoryLearnerWALPublication(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	require.NoError(t, os.WriteFile(filepath.Join(dir, ".mvcc-learner-genesis.json"), []byte("{}"), 0o600))
	published := inspectInventoryCopy(t, dir)
	require.NotContains(t, published.Blockers, "pending_publication")
	require.NotNil(t, published.WAL)
	require.NotNil(t, published.FSM)

	require.NoError(t, os.Rename(filepath.Join(dir, "wal"), filepath.Join(dir, ".mvcc-learner-wal")))
	pending := inspectInventoryCopy(t, dir)
	require.Contains(t, pending.Blockers, "pending_publication")
	require.NotContains(t, pending.Blockers, "directory_or_wal_unavailable")
	require.Equal(t, []string{"wal_or_snapshot"}, pending.Files.Pending)
	require.Nil(t, pending.WAL)
	require.Nil(t, pending.FSM)

	require.NoError(t, os.Rename(filepath.Join(dir, ".mvcc-learner-wal"), filepath.Join(dir, "wal.tmp")))
	pending = inspectInventoryCopy(t, dir)
	require.Contains(t, pending.Blockers, "pending_publication")
	require.NotContains(t, pending.Blockers, "directory_or_wal_unavailable")
	require.Nil(t, pending.WAL)
	require.Nil(t, pending.FSM)
}

func TestMVCCInventoryRejectsRunningCopy(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	owner, err := etcd.AcquireRaftDirectoryOwnership(dir)
	require.NoError(t, err)
	r := inspectInventoryCopy(t, dir)
	require.NoError(t, owner.Close())
	require.Contains(t, r.Blockers, "directory_or_wal_unavailable")
	require.Empty(t, inspectInventoryCopy(t, dir).Blockers)
}

func TestMVCCInventoryRequiresMatchingComparer(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	path := filepath.Join(dir, BootstrapOfflineDataPath)
	require.NoError(t, os.Rename(path, filepath.Join(dir, "v2")))
	db, err := pebble.Open(path, &pebble.Options{})
	require.NoError(t, err)
	require.NoError(t, db.Close())
	require.Contains(t, inspectInventoryCopy(t, dir).Blockers, "v1_or_missing_format")
	const declaration = "ELASTICKV-MVCC-FORMAT"
	require.NoError(t, os.Rename(filepath.Join(dir, "v2", declaration), filepath.Join(path, declaration)))
	require.Contains(t, inspectInventoryCopy(t, dir).Blockers, "fsm_unverified")
}

func TestMVCCInventoryParentTraversal(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	parent := filepath.Dir(dir)
	child := filepath.Join(parent, "child")
	require.NoError(t, os.Mkdir(child, 0o700))
	link := filepath.Join(parent, "link")
	target := filepath.Join(t.TempDir(), "target")
	require.NoError(t, os.MkdirAll(filepath.Join(target, "sub"), 0o700))
	require.NoError(t, os.Symlink(target, link))
	// Preserve the component before ".." in the actual CLI argument.
	suffix := "/../" + filepath.Base(dir)
	for _, prefix := range []string{filepath.Join(parent, "missing"), link, link + "/.", link + "/sub/.."} {
		report := InspectStoppedMVCC(t.Context(), prefix+suffix)
		require.Contains(t, report.Blockers, "invalid_directory")
		require.Nil(t, report.WAL)
		require.Nil(t, report.FSM)
	}
	require.Empty(t, InspectStoppedMVCC(t.Context(), child+suffix).Blockers)

	grandchild := filepath.Join(child, "grandchild")
	require.NoError(t, os.Mkdir(grandchild, 0o700))
	t.Chdir(grandchild)
	report := InspectStoppedMVCC(t.Context(), "../../"+filepath.Base(dir))
	require.Empty(t, report.Blockers)
	require.NotNil(t, report.WAL)
}

func TestMVCCInventoryRejectsUnsafeCopies(t *testing.T) {
	for _, tc := range []struct {
		name, blocker string
		breakCopy     func(*testing.T, string)
	}{
		{"link", "invalid_group_tree", func(t *testing.T, dir string) {
			t.Helper()
			require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(dir, "untrusted")))
		}},
		{"alias", "invalid_group_tree", func(t *testing.T, dir string) {
			t.Helper()
			require.NoError(t, os.Link(filepath.Join(dir, raftbootstrap.MarkerFile), filepath.Join(dir, "alias")))
		}},
		{"missing lock", "fsm_unverified", func(t *testing.T, dir string) {
			t.Helper()
			require.NoError(t, os.Remove(filepath.Join(dir, BootstrapOfflineDataPath, "LOCK")))
		}},
		{"invalid marker", "invalid_engine_marker", func(t *testing.T, dir string) {
			t.Helper()
			require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(inventorySecret), 0o600))
		}},
		{"invalid wal", "invalid_raft_generation", func(t *testing.T, dir string) {
			t.Helper()
			segments, err := filepath.Glob(filepath.Join(dir, "wal", "*.wal"))
			require.NoError(t, err)
			require.Len(t, segments, 1)
			require.NoError(t, os.WriteFile(segments[0], []byte(inventorySecret), 0o600))
		}},
		{"invalid snapshot", "invalid_raft_generation", func(t *testing.T, dir string) {
			t.Helper()
			snapshots, err := filepath.Glob(filepath.Join(dir, "snap", "*.snap"))
			require.NoError(t, err)
			require.Len(t, snapshots, 1)
			require.NoError(t, os.WriteFile(snapshots[0], []byte(inventorySecret), 0o600))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := inventoryFixture(t, 2, "EKVPBBL2")
			tc.breakCopy(t, dir)
			require.Contains(t, inspectInventoryCopy(t, dir).Blockers, tc.blocker)
		})
	}
}

func TestMVCCInventoryPendingBaselinePublication(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	require.NoError(t, os.Mkdir(dir+".baseline-"+strings.Repeat("a", 32), 0o700))
	report := inspectInventoryCopy(t, dir)
	require.Contains(t, report.Blockers, "pending_publication")
	require.Contains(t, report.Files.Pending, "baseline")
}

func TestMVCCInventoryRequiresProtectionVerificationForBoundBaseline(t *testing.T) {
	report := MVCCInventory{}
	report.checkFiles(&MVCCInventoryFiles{Declared: true, boundBaseline: true})
	require.Equal(t, []string{"verify_protection"}, report.Blockers)
}

func TestMVCCInventoryPendingSnapshotPublication(t *testing.T) {
	for _, mode := range []string{"backup alone", "backup beside replacement", "temporary payload", "broken snapshot", "staged snapshot", "spool", "corrupt backup"} {
		t.Run(mode, func(t *testing.T) {
			dir := inventoryFixture(t, 2, "EKVPBBL2")
			paths, err := filepath.Glob(filepath.Join(dir, "snap", "*.snap"))
			require.NoError(t, err)
			require.Len(t, paths, 1)
			file := paths[0]
			switch mode {
			case "temporary payload":
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "fsm-snap"), 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "fsm-snap", "copy.fsm.tmp"), []byte(inventorySecret), 0o600))
			case "staged snapshot":
				require.NoError(t, os.Mkdir(filepath.Join(dir, "snap", ".raft-snap-stage-test"), 0o700))
			case "spool":
				require.NoError(t, os.WriteFile(filepath.Join(dir, "elastickv-etcd-snapshot-42"), []byte(inventorySecret), 0o600))
			case "corrupt backup":
				require.NoError(t, os.WriteFile(file+".normalize-backup", []byte(inventorySecret), 0o600))
			case "broken snapshot":
				require.NoError(t, os.WriteFile(file+".broken", []byte(inventorySecret), 0o600))
			default:
				body, err := os.ReadFile(file)
				require.NoError(t, err)
				require.NoError(t, os.Rename(file, file+".normalize-backup"))
				if mode == "backup beside replacement" {
					require.NoError(t, os.WriteFile(file, body, 0o600))
				}
			}
			result := inspectInventoryCopy(t, dir)
			require.Contains(t, result.Blockers, "pending_publication")
			require.Nil(t, result.WAL, "startup can change the selected snapshot")
			require.Nil(t, result.FSM)
		})
	}
}

func TestMVCCInventoryReportsSnapshotBeforeFirstWAL(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	require.NoError(t, os.Rename(filepath.Join(dir, "wal"), filepath.Join(t.TempDir(), "wal")))
	snapshotDir := filepath.Join(dir, "fsm-snap")
	require.NoError(t, os.MkdirAll(snapshotDir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(snapshotDir, "restart-header.v1"), make([]byte, sha256.Size), 0o600))
	missing := inspectInventoryCopy(t, dir)
	require.Contains(t, missing.Blockers, "directory_or_wal_unavailable")
	require.Empty(t, missing.Files.Pending)

	path := filepath.Join(dir, "fsm-snap", "0000000000000001.fsm")
	require.NoError(t, os.WriteFile(path, []byte("unpublished snapshot"), 0o600))
	result := inspectInventoryCopy(t, dir)
	require.Equal(t, []string{"pending_publication"}, result.Blockers)
	require.Equal(t, []string{"snapshot"}, result.Files.Pending)
	require.Nil(t, result.WAL)
	require.Nil(t, result.FSM)
}

func TestMVCCInventoryUnknownFileState(t *testing.T) {
	for _, path := range []string{raftbootstrap.MarkerFile, "bootstrap-policy"} {
		t.Run(path, func(t *testing.T) {
			dir := inventoryFixture(t, 2, "")
			require.NoError(t, os.Mkdir(filepath.Join(dir, "encryption"), 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "encryption", "keys.json"), []byte(inventorySecret), 0o600))
			if path == raftbootstrap.MarkerFile {
				require.NoError(t, os.WriteFile(filepath.Join(dir, path), []byte(inventorySecret), 0o600))
			} else {
				require.NoError(t, os.Mkdir(filepath.Join(dir, path), 0o700))
			}
			r := inspectInventoryCopy(t, dir)
			require.NotEmpty(t, r.Blockers)
			require.Nil(t, r.Files)
		})
	}
}

func TestMVCCInventoryRejectsSnapshotAlias(t *testing.T) {
	dir := inventoryFixture(t, 2, "EKVPBBL2")
	folder := filepath.Join(dir, "snap")
	canonical := filepath.Join(folder, "0000000000000003-0000000000000002.snap")
	alias := filepath.Join(folder, "0000000000000001-0000000000000001.snap")
	data, err := os.ReadFile(canonical)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(alias, data, 0o600))
	// Keep the embedded metadata and both outer checksums valid. Startup
	// examines the higher filename first, and would see a legacy image.
	snapshot, err := snap.Read(zap.NewNop(), canonical)
	require.NoError(t, err)
	copy(snapshot.Data, "EKVPBBL1")
	require.NoError(t, snap.New(zap.NewNop(), folder).SaveSnap(snapshot))
	report := inspectInventoryCopy(t, dir)
	require.Contains(t, report.Blockers, "invalid_raft_generation")
	require.Nil(t, report.WAL)
}

func TestMVCCInventoryLegacyImportPending(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	st, err := store.NewPebbleStore(filepath.Join(dir, BootstrapOfflineDataPath))
	require.NoError(t, err)
	importer := testutil.RequireType[interface {
		ImportVersions(context.Context, store.ImportVersionsOptions) (store.ImportVersionsResult, error)
	}](t, st)
	_, err = importer.ImportVersions(t.Context(), store.ImportVersionsOptions{JobID: 7, BracketID: 1, BatchSeq: 1, Cursor: []byte(inventorySecret)})
	require.NoError(t, err)
	require.NoError(t, st.Close())
	report := inspectInventoryCopy(t, dir)
	require.NotNil(t, report.FSM)
	require.True(t, report.FSM.History.UnfinishedMigration)
	require.Contains(t, report.Blockers, "history_or_export_pending")
}

func TestMVCCInventoryOnlineControlResidue(t *testing.T) {
	for _, kind := range []string{"empty", "frame", "receipt"} {
		t.Run(kind, func(t *testing.T) {
			applied := uint64(1)
			if kind == "empty" {
				applied = 2
			}
			dir := inventoryFixture(t, applied, "")
			st, err := store.NewPebbleStore(filepath.Join(dir, BootstrapOfflineDataPath))
			require.NoError(t, err)
			control := testutil.RequireType[store.RaftControlMetadataStore](t, st)
			applier := testutil.RequireType[store.RaftEntryApplier](t, st)
			require.NoError(t, applier.ApplyRaftEntry(t.Context(), 2, func(ctx context.Context) error {
				if kind == "empty" {
					return nil
				}
				// Encode the durable online-split key, then publish through
				// the synced Raft control API; no legacy import receipt exists.
				key := []byte(store.RaftControlReceiptKeyPrefix + "online-split/v1/" + kind + "/")
				key = binary.BigEndian.AppendUint64(key, 7)
				key = binary.BigEndian.AppendUint64(key, 1)
				return control.StageRaftControlMetadata(ctx, key, []byte(inventorySecret))
			}))
			require.NoError(t, st.Close())
			report := inspectInventoryCopy(t, dir)
			require.NotNil(t, report.FSM)
			require.NotNil(t, report.FSM.History)
			require.Equal(t, uint64(2), report.FSM.AppliedIndex)
			require.Equal(t, kind != "empty", report.FSM.History.UnfinishedMigration)
			if kind == "empty" {
				require.Empty(t, report.Blockers)
			} else {
				require.Equal(t, []string{"history_or_export_pending"}, report.Blockers)
			}
		})
	}
}

func TestMVCCInventoryReclamationBlocker(t *testing.T) {
	for _, count := range []int{0, 2} {
		report := MVCCInventory{}
		report.checkHistory(&store.OfflineMVCCHistory{PendingReclamations: count})
		if count == 0 {
			require.Empty(t, report.Blockers)
		} else {
			require.Equal(t, []string{"history_or_export_pending"}, report.Blockers)
		}
	}
}

func TestMVCCInventorySnapshotAheadOfFSM(t *testing.T) {
	// Preserve a valid snapshot at 2 and replace only the canonical FSM.
	dir := inventoryFixture(t, 2, "EKVPBBL2")
	behind := inventoryFixture(t, 1, "")
	db := filepath.Join(dir, BootstrapOfflineDataPath)
	require.NoError(t, os.Rename(db, filepath.Join(t.TempDir(), "original")))
	require.NoError(t, os.Rename(filepath.Join(behind, BootstrapOfflineDataPath), db))
	report := inspectInventoryCopy(t, dir)
	require.NotNil(t, report.WAL)
	require.Equal(t, uint64(2), report.WAL.SnapshotIndex)
	require.NotNil(t, report.FSM)
	require.Equal(t, uint64(1), report.FSM.AppliedIndex)
	require.Equal(t, []string{"snapshot_ahead_of_fsm"}, report.Blockers)
}

func TestMVCCInventoryPendingReplayRecord(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	// The stage directory is gone. Only the uncommitted record remains.
	const stage = "fsm.db-startup-replay-abc"
	cut := store.MVCCStartupCut{
		Activation: store.MVCCActivation{Group: 7, Index: 2, Term: 3, ConfigurationIndex: 1, Lineage: [16]byte{1}, EntryDigest: [32]byte{2}},
		Commit:     2, WALDigest: [32]byte{3},
	}
	body, err := json.Marshal(map[string]any{
		"Version": 1, "Committed": false, "Stage": stage, "SourceIndex": 1, "SourceGeneration": [32]byte{1}, "Cut": cut,
		"Format": store.MemComparableMigrationResult{
			Format: "elastickv.mvcc.memcomparable.v2", ReplayGeneration: stage, ReplayActivation: cut.Activation.Index,
			Cut: store.MemComparableMigrationCut{AppliedIndex: cut.Commit, RaftDigest: hex.EncodeToString(cut.WALDigest[:])},
		},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "fsm.db-startup-replay.json"), body, 0o600))
	report := inspectInventoryCopy(t, dir)
	require.NotNil(t, report.FSM)
	require.Equal(t, "pending", report.FSM.Replay)
	require.Equal(t, []string{"pending_publication"}, report.Blockers)
}

func TestMVCCInventoryUnknownConfigurationEpoch(t *testing.T) {
	dir := inventoryFixtureWithPrefix(t, 2, "EKVPBBL2", false)
	report := inspectInventoryCopy(t, dir)
	require.NotNil(t, report.WAL)
	require.Equal(t, []string{"7"}, report.WAL.Voters)
	require.Zero(t, report.WAL.ConfigurationIndex)
	require.Equal(t, []string{"configuration_epoch_unknown"}, report.Blockers)
	body, err := json.Marshal(report.WAL)
	require.NoError(t, err)
	require.NotContains(t, string(body), `"configuration_index"`)
}

func TestMVCCInventoryHistoryBlockers(t *testing.T) {
	for _, h := range []*store.OfflineMVCCHistory{{Held: true}, {UnfinishedMigration: true}, {PendingCompaction: true}} {
		var r MVCCInventory
		r.checkHistory(h)
		require.Equal(t, []string{"history_or_export_pending"}, r.Blockers)
	}
}

func TestMVCCInventoryRequiresReceiptForRebasedHistoryWithoutOriginFile(t *testing.T) {
	report := MVCCInventory{
		WAL: &etcd.OfflineMVCCWAL{Commit: 8, SnapshotIndex: 7, ConfigurationIndex: 2},
		FSM: &store.OfflineMVCCInventory{AppliedIndex: 8, ConfigurationIndex: 2, History: &store.OfflineMVCCHistory{Rebased: true}},
	}
	report.checkFSM()
	require.Equal(t, []string{"verify_external_receipt"}, report.Blockers)

	report.Blockers = nil
	report.FSM.History.Rebased = false
	report.snapshotEvidence = &store.OfflineMVCCSnapshotEvidence{Rebased: true}
	report.checkFSM()
	require.Equal(t, []string{"verify_external_receipt"}, report.Blockers)
}

func TestMVCCInventoryConfigurationCut(t *testing.T) {
	for _, index := range []uint64{1, 2} {
		r := MVCCInventory{WAL: &etcd.OfflineMVCCWAL{Commit: 2, ConfigurationIndex: 1}, FSM: &store.OfflineMVCCInventory{AppliedIndex: 2, ConfigurationIndex: index, History: &store.OfflineMVCCHistory{}}}
		r.checkFSM()
		if index == 1 {
			require.Empty(t, r.Blockers)
		} else {
			require.Equal(t, []string{"configuration_epoch_mismatch"}, r.Blockers)
		}
	}
}

func TestMVCCInventoryExternalOrigin(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	path := filepath.Join(dir, "external-restore-origin.json")
	const base = `{"version":2,"index":7,"term":1,"fsm_payload_sha256":"0000000000000000000000000000000000000000000000000000000000000000"`
	for _, raw := range []string{"{", base + "}", base + `,"completed":true}`} {
		require.NoError(t, os.WriteFile(path, []byte(raw), 0o600))
		require.Contains(t, InspectStoppedMVCC(t.Context(), dir).Blockers, "invalid_raft_generation")
	}
}

func TestMVCCInventoryCompletedExternalOrigin(t *testing.T) {
	root := t.TempDir()
	source, err := store.NewPebbleStore(filepath.Join(root, "source"))
	require.NoError(t, err)
	require.NoError(t, testutil.RequireType[interface{ SetDurableAppliedIndex(uint64) error }](t, source).SetDurableAppliedIndex(8))
	physical, err := source.Snapshot()
	require.NoError(t, err)
	var payload bytes.Buffer
	_, err = payload.Write(binary.BigEndian.AppendUint64([]byte("EKVTHLC1"), 1))
	require.NoError(t, err)
	_, err = physical.WriteTo(&payload)
	require.NoError(t, err)
	require.NoError(t, physical.Close())
	require.NoError(t, source.Close())
	input := filepath.Join(root, "physical.fsm")
	require.NoError(t, os.WriteFile(input, payload.Bytes(), 0o600))
	dir := filepath.Join(root, "destination")
	result, err := etcd.PreparePhysicalSnapshotRestore(etcd.PhysicalSnapshotRestoreOptions{
		Context: t.Context(), InputFSMPath: input, DataDir: dir, Index: 42, Term: 7,
		Peers: []etcd.Peer{{NodeID: 7, ID: "n7", Address: "127.0.0.1:12007"}},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerLegacyFenced), 0o600))
	origin, err := json.Marshal(map[string]any{
		"version": 2, "index": 42, "term": 7, "crc32c": result.CRC32C,
		"fsm_payload_sha256": result.PayloadSHA256, "completed": true,
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "external-restore-origin.json"), origin, 0o600))

	destination, err := store.NewPebbleStore(filepath.Join(dir, BootstrapOfflineDataPath))
	require.NoError(t, err)
	require.NoError(t, testutil.RequireType[interface{ SetDurableAppliedIndex(uint64) error }](t, destination).SetDurableAppliedIndex(42))
	require.NoError(t, destination.Close())
	report := inspectInventoryCopy(t, dir)
	require.NotNil(t, report.WAL, report.Blockers)
	require.NotNil(t, report.FSM, report.Blockers)
	require.True(t, report.WAL.ExternalOrigin)
	require.Equal(t, uint64(42), report.WAL.SnapshotIndex)
	require.Equal(t, "EKVPBBL2", report.WAL.SnapshotFormat)
	require.Contains(t, report.Blockers, "verify_external_receipt")
}

func TestMVCCInventoryConfigurationMembers(t *testing.T) {
	r := MVCCInventory{WAL: &etcd.OfflineMVCCWAL{Commit: 4, ConfigurationIndex: 3, Voters: []string{"7"}, Learners: []string{"8"}}, FSM: &store.OfflineMVCCInventory{AppliedIndex: 4, ConfigurationIndex: 3, ConfigurationMembers: []uint64{7, 8}, History: &store.OfflineMVCCHistory{}}}
	r.checkFSM()
	require.Empty(t, r.Blockers)
	r.FSM.ConfigurationMembers = []uint64{7}
	r.checkFSM()
	require.Equal(t, []string{"configuration_members_mismatch"}, r.Blockers)
	r.Blockers = nil
	r.FSM.ConfigurationMembers = []uint64{7, 9}
	r.checkFSM()
	require.Equal(t, []string{"configuration_members_mismatch"}, r.Blockers)
}

func TestMVCCInventoryChecksSelectedSnapshotConfigurationMembers(t *testing.T) {
	for _, tc := range []struct {
		member, epoch uint64
		blocker       string
	}{{7, 1, ""}, {8, 1, "snapshot_configuration_members_mismatch"}, {7, 2, "snapshot_configuration_epoch_mismatch"}} {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerLegacyFenced), 0o600))
		writeInventoryNamespaceFixture(t, filepath.Join(dir, BootstrapOfflineDataPath), 1, 2, []uint64{7})
		snapshot := writeInventoryNamespaceFixture(t, filepath.Join(t.TempDir(), "snapshot"), tc.epoch, 2, []uint64{tc.member})
		inventoryFixtureWAL(t, dir, snapshot, true, nil, nil)

		report := inspectInventoryCopy(t, dir)
		require.NotNil(t, report.FSM)
		require.Equal(t, []uint64{7}, report.FSM.ConfigurationMembers)
		if tc.blocker == "" {
			require.Empty(t, report.Blockers)
		} else {
			require.Equal(t, []string{tc.blocker}, report.Blockers)
		}
	}
}

func TestMVCCInventoryUsesSnapshotEpochBeforeCommittedTailChange(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerLegacyFenced), 0o600))
	writeInventoryNamespaceFixture(t, filepath.Join(dir, BootstrapOfflineDataPath), 3, 3, []uint64{7, 8})
	snapshot := writeInventoryNamespaceFixture(t, filepath.Join(t.TempDir(), "snapshot"), 1, 2, []uint64{7})
	inventoryFixtureWAL(t, dir, snapshot, true, nil, nil)

	marker := walpb.Snapshot{Index: proto.Uint64(2), Term: proto.Uint64(3), ConfState: &raftpb.ConfState{Voters: []uint64{7}}}
	w, err := wal.Open(zap.NewNop(), filepath.Join(dir, "wal"), &marker)
	require.NoError(t, err)
	_, _, _, err = w.ReadAll()
	require.NoError(t, err)
	change, err := proto.Marshal(&raftpb.ConfChange{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(8)})
	require.NoError(t, err)
	require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(3), Vote: proto.Uint64(7), Commit: proto.Uint64(3)}, []*raftpb.Entry{
		{Index: proto.Uint64(3), Term: proto.Uint64(3), Type: raftpb.EntryConfChange.Enum(), Data: change},
	}))
	require.NoError(t, w.Close())

	report := inspectInventoryCopy(t, dir)
	require.Empty(t, report.Blockers)
	require.Equal(t, uint64(1), report.WAL.SnapshotEpoch)
	require.Equal(t, uint64(3), report.WAL.ConfigurationIndex)
	require.Equal(t, []uint64{7}, report.WAL.SnapshotMembers)
	require.Equal(t, []uint64{7, 8}, report.FSM.ConfigurationMembers)
}

func writeInventoryNamespaceFixture(t *testing.T, path string, epoch, applied uint64, members []uint64) []byte {
	t.Helper()
	st, err := store.NewPebbleStore(path)
	require.NoError(t, err)
	defer func() { require.NoError(t, st.Close()) }()
	value, err := store.EncodeMigrationNamespaceConfiguration(store.MigrationNamespaceConfiguration{
		Index: epoch, Version: store.MigrationNamespaceVersion, ActivatedAt: 1, Members: members,
	})
	require.NoError(t, err)
	mutation := &store.KVPairMutation{Op: store.OpTypePut, Key: store.MigrationConfigurationIndexKey(), Value: value}
	require.NoError(t, st.ApplyMutationsRaftAt(t.Context(), []*store.KVPairMutation{mutation}, nil, 1, 1, applied))
	image, err := st.Snapshot()
	require.NoError(t, err)
	defer func() { require.NoError(t, image.Close()) }()
	var payload bytes.Buffer
	_, err = image.WriteTo(&payload)
	require.NoError(t, err)
	header := binary.BigEndian.AppendUint64([]byte("EKVTHLC1"), 1)
	return append(header, payload.Bytes()...)
}

func TestMVCCInventoryReportsSnapshotReclamationMismatch(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	fsmDir := filepath.Join(dir, BootstrapOfflineDataPath)
	st, err := store.NewPebbleStore(fsmDir)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	applier := testutil.RequireType[store.RaftEntryApplier](t, st)
	activator := testutil.RequireType[store.MVCCActivationStore](t, st)
	history := testutil.RequireType[store.MVCCHistoryRetainer](t, st)
	reclaimer := testutil.RequireType[store.MVCCHistoryReclaimer](t, st)
	readiness := testutil.RequireType[store.MigrationTargetReadinessRaftWriter](t, st)
	key := []byte("key")
	require.NoError(t, st.DeleteAt(ctx, key, 10))
	require.NoError(t, applier.ApplyRaftEntry(ctx, 8, func(tx context.Context) error {
		return activator.StageMVCCActivation(tx, store.MVCCActivation{Group: 7, Index: 8, Term: 3,
			ConfigurationIndex: 1, Lineage: [16]byte{1}, EntryDigest: [32]byte{1}})
	}))
	hold := store.MVCCHistoryHold{Source: store.MigrationCaptureIdentity{JobID: 4, SourceGroupID: 7,
		Generation: 1, Index: 8, Lineage: [32]byte{1}}, ConfigurationIndex: 1, PrepareIndex: 9,
		Start: []byte("a"), End: []byte("z")}
	_, err = history.ApplyMVCCHistoryHold(ctx, 9, hold, store.MVCCHistoryPrepare)
	require.NoError(t, err)
	hold.Floor = 10
	_, err = history.ApplyMVCCHistoryHold(ctx, 10, hold, store.MVCCHistoryConfirm)
	require.NoError(t, err)
	require.NoError(t, readiness.ApplyTargetStagedReadinessAt(ctx, store.TargetStagedReadinessState{
		JobID: 4, MigrationJobID: 4, Armed: true, SourceReadFence: true, SourceWriteFence: true,
		MinWriteTSExclusive: 10, RetentionPinTS: 10, RouteStart: hold.Start, RouteEnd: hold.End,
	}, 11))
	earlier := readInventoryReclamationSnapshot(t, st, 11)
	reclaim := store.MVCCHistoryReclamation{Hold: hold, Key: key, AnchorTS: 10, DeleteIndex: 12,
		AnchorDigest: store.MVCCPromotionDigest(store.MVCCVersion{Key: key, CommitTS: 10, Tombstone: true})}
	require.NoError(t, reclaimer.BeginMVCCHistoryReclamation(ctx, reclaim))
	_, err = reclaimer.RecheckMVCCHistoryReclamation(ctx, reclaim, 7)
	require.NoError(t, err)
	require.NoError(t, reclaimer.ReleaseMVCCHistoryReclamation(ctx, 13, reclaim))
	evidence := readInventoryReclamationSnapshot(t, st, 13)

	report := MVCCInventory{
		WAL:              &etcd.OfflineMVCCWAL{Commit: 13, SnapshotIndex: 13},
		FSM:              &store.OfflineMVCCInventory{AppliedIndex: 13, History: &store.OfflineMVCCHistory{}},
		snapshotEvidence: evidence,
	}
	report.checkFSM()
	require.Contains(t, report.Blockers, "snapshot_reclamation_boundary_mismatch")

	require.NoError(t, st.Close())
	require.NoError(t, withInventoryData(ctx, dir, func(db *pebble.DB) error {
		report.FSM, err = store.InspectOfflineMVCC(ctx, fsmDir, db, 13)
		return err
	}))
	report.Blockers = nil
	report.WAL.SnapshotIndex = 11
	report.snapshotEvidence = earlier
	report.checkFSM()
	require.NotContains(t, report.Blockers, "snapshot_reclamation_boundary_mismatch")
}

func readInventoryReclamationSnapshot(t *testing.T, st store.MVCCStore, index uint64) *store.OfflineMVCCSnapshotEvidence {
	t.Helper()
	image, err := st.Snapshot()
	require.NoError(t, err)
	defer func() { require.NoError(t, image.Close()) }()
	var snapshot bytes.Buffer
	_, err = image.WriteTo(&snapshot)
	require.NoError(t, err)
	_, evidence, err := store.InspectMVCCSnapshotEvidence(t.Context(), &snapshot, index, index, false)
	require.NoError(t, err)
	return evidence
}

func TestMVCCInventoryHistoricalActivation(t *testing.T) {
	r := MVCCInventory{WAL: &etcd.OfflineMVCCWAL{Commit: 4}, FSM: &store.OfflineMVCCInventory{AppliedIndex: 4, Activation: &store.OfflineMVCCActivation{Index: 2}, History: &store.OfflineMVCCHistory{}}}
	r.checkFSM()
	require.Equal(t, []string{"verify_external_receipt"}, r.Blockers)
}

func TestMVCCInventoryRestoreDirectory(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	require.NoError(t, os.Mkdir(filepath.Join(dir, "fsm.db.restore-tmp"), 0o700))
	r := inspectInventoryCopy(t, dir)
	require.Contains(t, r.Blockers, "pending_publication")
	require.Contains(t, r.Files.Pending, "restore")
}

func TestMVCCInventoryReportsPendingInitialBootstrap(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	require.NoError(t, os.Remove(filepath.Join(dir, raftbootstrap.MarkerFile)))
	staged := filepath.Join(dir, "."+raftbootstrap.MarkerFile+"-initial.tmp")
	require.NoError(t, os.WriteFile(staged, []byte(raftbootstrap.MarkerLegacyFenced), 0o600))
	report := inspectInventoryCopy(t, dir)
	require.Contains(t, report.Blockers, "invalid_engine_marker")
	require.Contains(t, report.Blockers, "pending_publication")
	require.NotNil(t, report.Files)
	require.Contains(t, report.Files.Pending, "bootstrap")
	require.Nil(t, report.FSM)
	require.FileExists(t, filepath.Join(dir, BootstrapOfflineDataPath, "ELASTICKV-MVCC-FORMAT"))
	files, err := json.Marshal(report.Files)
	require.NoError(t, err)
	require.JSONEq(t, `{"pending":["bootstrap"]}`, string(files))
}

func TestMVCCInventoryReportsStagedSnapshotWithoutEngineMarker(t *testing.T) {
	for _, tc := range []struct {
		name     string
		wal      bool
		emptyWAL bool
	}{{name: "before WAL"}, {name: "empty WAL directory", emptyWAL: true}, {name: "with WAL", wal: true}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := inventoryFixture(t, 2, "")
			require.NoError(t, os.Remove(filepath.Join(dir, raftbootstrap.MarkerFile)))
			if !tc.wal {
				walDir := filepath.Join(dir, "wal")
				require.NoError(t, os.Rename(walDir, filepath.Join(t.TempDir(), "wal")))
				if tc.emptyWAL {
					require.NoError(t, os.Mkdir(walDir, 0o700))
				}
			}
			snapshotDir := filepath.Join(dir, "fsm-snap")
			require.NoError(t, os.MkdirAll(snapshotDir, 0o700))
			if tc.wal {
				full := filepath.Join(snapshotDir, "0000000000000001.fsm")
				require.NoError(t, os.WriteFile(full, []byte("completed snapshot"), 0o600))
				report := inspectInventoryCopy(t, dir)
				require.Equal(t, []string{"invalid_engine_marker"}, report.Blockers)
				require.Nil(t, report.Files)
			}
			for _, staged := range []string{
				filepath.Join(snapshotDir, "0000000000000001.fsm.tmp"),
				filepath.Join(dir, "elastickv-etcd-snapshot-42"),
			} {
				require.NoError(t, os.WriteFile(staged, []byte("unpublished snapshot"), 0o600))
				report := inspectInventoryCopy(t, dir)
				require.ElementsMatch(t, []string{"invalid_engine_marker", "pending_publication"}, report.Blockers)
				require.Nil(t, report.WAL)
				require.Nil(t, report.FSM)
				files, err := json.Marshal(report.Files)
				require.NoError(t, err)
				require.JSONEq(t, `{"pending":["snapshot"]}`, string(files))
				require.NoError(t, os.Remove(staged))
			}
		})
	}
}

func TestMVCCInventoryIgnoresRetiredSnapshotBackup(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	require.NoError(t, os.Mkdir(filepath.Join(dir, BootstrapOfflineDataPath+"-restore-discard-tail"), 0o700))
	report := inspectInventoryCopy(t, dir)
	require.NotContains(t, report.Blockers, "pending_publication")
	require.NotNil(t, report.WAL)
	require.NotNil(t, report.FSM)
}

func TestMVCCInventoryProtectedMarkerOnly(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerV2), 0o600))
	r := inspectInventoryCopy(t, dir)
	require.True(t, r.Files.Protected)
	require.Contains(t, r.Blockers, "verify_protection")
}

func TestMVCCInventoryUnpublishedSnapshot(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	path := filepath.Join(dir, "snap")
	require.NoError(t, os.MkdirAll(path, 0o700))
	require.NoError(t, snap.New(zap.NewNop(), path).SaveSnap(&raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(2), Term: proto.Uint64(3), ConfState: &raftpb.ConfState{Voters: []uint64{7}}}, Data: []byte("unpublished")}))
	r := inspectInventoryCopy(t, dir)
	require.Contains(t, r.Blockers, "pending_publication")
	require.Nil(t, r.WAL)
}

func TestMVCCInventoryLogicalWorkingDirectory(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	physical := t.TempDir()
	work := filepath.Join(physical, "work")
	require.NoError(t, os.Mkdir(work, 0o700))
	link := filepath.Join(filepath.Dir(dir), "logical")
	require.NoError(t, os.Symlink(work, link))
	require.NoError(t, os.Mkdir(filepath.Join(physical, filepath.Base(dir)), 0o700))
	t.Chdir(work)
	t.Setenv("PWD", link)
	report := InspectStoppedMVCC(t.Context(), "../"+filepath.Base(dir))
	require.NotEmpty(t, report.Blockers)
	require.Nil(t, report.WAL)
}

func TestMVCCInventoryBoundWALAlone(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	require.NoError(t, os.Rename(filepath.Join(dir, "wal"), filepath.Join(filepath.Dir(dir), "previous")))
	inventoryFixtureWAL(t, dir, nil, true, []byte("EKVWID01"), nil)
	report := inspectInventoryCopy(t, dir)
	require.NotNil(t, report.WAL)
	require.True(t, report.WAL.BoundIdentity)
	require.Equal(t, []string{"verify_protection"}, report.Blockers)
}

func TestMVCCInventoryUnpublishedPayload(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	folder := filepath.Join(dir, "fsm-snap")
	require.NoError(t, os.MkdirAll(folder, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(folder, "0000000000000002.fsm"), []byte("unpublished"), 0o600))
	report := inspectInventoryCopy(t, dir)
	require.Contains(t, report.Blockers, "pending_publication")
	require.Nil(t, report.WAL)
}

func TestMVCCInventoryParentAlias(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	alias := filepath.Join(t.TempDir(), "alias")
	require.NoError(t, os.Symlink(filepath.Dir(dir), alias))
	report := InspectStoppedMVCC(t.Context(), filepath.Join(alias, filepath.Base(dir)))
	require.NotEmpty(t, report.Blockers)
	require.Nil(t, report.WAL)
	require.Nil(t, report.FSM)
}

func TestMVCCInventoryOuterCutover(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	st, err := store.NewPebbleStore(filepath.Join(dir, BootstrapOfflineDataPath))
	require.NoError(t, err)
	snap, err := st.Snapshot()
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	require.NoError(t, st.Close())
	v1 := binary.BigEndian.AppendUint64([]byte("EKVTHLC1"), 1)
	v2 := binary.BigEndian.AppendUint16([]byte("EKVTHLC2"), 16)
	v2 = binary.BigEndian.AppendUint64(v2, 1)
	v2 = binary.BigEndian.AppendUint64(v2, 1)
	checkpoint := binary.BigEndian.AppendUint16([]byte("EKVTHLC2"), 64)
	checkpoint = binary.BigEndian.AppendUint64(checkpoint, 1)
	checkpoint = binary.BigEndian.AppendUint64(checkpoint, 0)
	checkpoint = append(checkpoint, "EKVENCP1"...)
	checkpoint = binary.BigEndian.AppendUint64(checkpoint, 2)
	digest := [32]byte{1}
	checkpoint = append(checkpoint, digest[:]...)
	for i, hdr := range [][]byte{v1, v2, checkpoint} {
		var report MVCCInventory
		format, err := report.inspectSnapshot(t.Context(), io.MultiReader(bytes.NewReader(hdr), bytes.NewReader(image.Bytes())), 2, false)
		require.NoError(t, err)
		require.Equal(t, "EKVPBBL2", format)
		if i == 0 {
			require.Empty(t, report.Blockers)
		} else {
			require.Equal(t, []string{"verify_encryption"}, report.Blockers)
		}
	}
}

func TestMVCCInventoryFrozenSnapshotBeforeNativePin(t *testing.T) {
	for _, tc := range []struct {
		name     string
		applied  uint64
		tail     []byte
		retained bool
	}{
		{"retained no-op", 2, []byte{}, true},
		{"retained data entry without a durable effect", 2, []byte("command"), true},
		{"received without sender entry", 2, []byte{}, false},
		{"embedded index ahead of cut", 4, []byte{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testInventoryFrozenSnapshot(t, tc.applied, tc.tail, tc.retained)
		})
	}
}

func testInventoryFrozenSnapshot(t *testing.T, applied uint64, tail []byte, retained bool) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerLegacyFenced), 0o600))
	st, err := store.NewPebbleStore(filepath.Join(dir, BootstrapOfflineDataPath))
	require.NoError(t, err)
	index := testutil.RequireType[interface{ SetDurableAppliedIndex(uint64) error }](t, st)
	require.NoError(t, index.SetDurableAppliedIndex(applied))
	image, err := st.Snapshot()
	require.NoError(t, err)
	var body bytes.Buffer
	_, err = image.WriteTo(&body)
	require.NoError(t, err)
	require.NoError(t, image.Close())
	require.NoError(t, index.SetDurableAppliedIndex(3))
	require.NoError(t, st.Close())
	inventoryFixtureWAL(t, dir, body.Bytes(), retained, nil, tail)
	report := inspectInventoryCopy(t, dir)
	if applied > 3 {
		require.Contains(t, report.Blockers, "invalid_raft_generation")
		require.Nil(t, report.WAL)
		require.Nil(t, report.FSM)
		return
	}
	if retained {
		require.Empty(t, report.Blockers)
	} else {
		require.Equal(t, []string{"configuration_epoch_unknown"}, report.Blockers)
	}
	require.NotNil(t, report.WAL)
	require.Equal(t, uint64(3), report.WAL.SnapshotIndex)
	require.Equal(t, "EKVPBBL2", report.WAL.SnapshotFormat)
}

func TestMVCCInventoryStagedProtection(t *testing.T) {
	for _, tc := range []struct {
		prefix              string
		registry, protected bool
	}{
		{"J/activation-prepared/", false, true}, {"J/activation-prepared/", true, true}, {"P/", false, true}, {"B/activation/", false, true}, {"P/opaque", false, false},
	} {
		dir := inventoryFixture(t, 2, "")
		require.Empty(t, inspectInventoryCopy(t, dir).Blockers)
		st, err := store.NewPebbleStore(filepath.Join(dir, BootstrapOfflineDataPath))
		require.NoError(t, err)
		control := testutil.RequireType[store.RaftControlMetadataStore](t, st)
		require.NoError(t, control.ApplyRaftControlMetadata(t.Context(), func(ctx context.Context) error {
			key := append([]byte(tc.prefix), bytes.Repeat([]byte{1}, 16)...)
			return control.StageRaftControlMetadata(ctx, binary.BigEndian.AppendUint64(key, 7), []byte(inventorySecret))
		}))
		if tc.registry {
			reg, err := store.WriterRegistryFor(st)
			require.NoError(t, err)
			require.NoError(t, reg.SetRegistryRow(encryption.RegistryKey(5, 3), encryption.EncodeRegistryValue(encryption.RegistryValue{})))
		}
		require.NoError(t, st.Close())
		report := inspectInventoryCopy(t, dir)
		require.Equal(t, tc.protected, report.FSM.ProtectedEvidence)
		if tc.protected {
			require.Contains(t, report.Blockers, "verify_protection")
		} else {
			require.Empty(t, report.Blockers)
		}
		if tc.registry {
			require.True(t, report.FSM.EncryptedRowsOrRegistry)
			require.Contains(t, report.Blockers, "verify_encryption")
		}
		require.Equal(t, uint64(2), report.FSM.AppliedIndex)
	}
}

func TestMVCCInventorySnapshotOnlyProtection(t *testing.T) {
	for _, registry := range []bool{false, true} {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerLegacyFenced), 0o600))
		st, err := store.NewPebbleStore(filepath.Join(dir, BootstrapOfflineDataPath))
		require.NoError(t, err)
		require.NoError(t, testutil.RequireType[interface{ SetDurableAppliedIndex(uint64) error }](t, st).SetDurableAppliedIndex(2))
		control := testutil.RequireType[store.RaftControlMetadataStore](t, st)
		key := append([]byte("J/activation-prepared/"), bytes.Repeat([]byte{1}, 24)...)
		require.NoError(t, control.ApplyRaftControlMetadata(t.Context(), func(ctx context.Context) error {
			return control.StageRaftControlMetadata(ctx, key, []byte(inventorySecret))
		}))
		if registry {
			reg, err := store.WriterRegistryFor(st)
			require.NoError(t, err)
			require.NoError(t, reg.SetRegistryRow(encryption.RegistryKey(5, 3), encryption.EncodeRegistryValue(encryption.RegistryValue{})))
		}
		image, err := st.Snapshot()
		require.NoError(t, err)
		var body bytes.Buffer
		_, err = image.WriteTo(&body)
		require.NoError(t, err)
		require.NoError(t, image.Close())
		require.NoError(t, control.ApplyRaftControlMetadata(t.Context(), func(ctx context.Context) error {
			return control.DeleteRaftControlMetadata(ctx, key)
		}))
		require.NoError(t, st.Close())
		inventoryFixtureWAL(t, dir, body.Bytes(), true, nil, nil)
		report := inspectInventoryCopy(t, dir)
		require.Contains(t, report.Blockers, "verify_protection")
		if registry {
			require.Contains(t, report.Blockers, "verify_encryption")
		}
	}
}

func TestMVCCInventoryCorruptTableReportsBlocker(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	dataDir := filepath.Join(dir, BootstrapOfflineDataPath)
	comparer, err := store.OfflineMVCCComparer(dataDir)
	require.NoError(t, err)
	db, err := pebble.Open(dataDir, &pebble.Options{Comparer: comparer})
	require.NoError(t, err)
	require.NoError(t, db.Flush())
	require.NoError(t, db.Close())
	tables, err := filepath.Glob(filepath.Join(dataDir, "*.sst"))
	require.NoError(t, err)
	require.NotEmpty(t, tables)
	for _, table := range tables {
		raw, err := os.ReadFile(table)
		require.NoError(t, err)
		require.NotEmpty(t, raw)
		raw[0] ^= 1
		require.NoError(t, os.WriteFile(table, raw, 0600))
	}
	report := inspectInventoryCopy(t, dir)
	require.Contains(t, report.Blockers, "fsm_unverified")
	require.Nil(t, report.FSM)
}

func TestMVCCInventorySnapshotActivationMatchesFSM(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerLegacyFenced), 0600))
	dbPath := filepath.Join(dir, BootstrapOfflineDataPath)
	st, err := store.NewPebbleStore(dbPath)
	require.NoError(t, err)
	applier := testutil.RequireType[store.RaftEntryApplier](t, st)
	activator := testutil.RequireType[store.MVCCActivationStore](t, st)
	require.NoError(t, applier.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		return activator.StageMVCCActivation(tx, store.MVCCActivation{Group: 1<<53 + 1, Index: 2, Term: 3, ConfigurationIndex: 1, Lineage: [16]byte{1}, EntryDigest: [32]byte{2}})
	}))
	image, err := st.Snapshot()
	require.NoError(t, err)
	var body bytes.Buffer
	_, err = image.WriteTo(&body)
	require.NoError(t, err)
	require.NoError(t, image.Close())
	require.NoError(t, st.Close())
	inventoryFixtureWAL(t, dir, body.Bytes(), true, nil, nil)
	report := inspectInventoryCopy(t, dir)
	require.NotNil(t, report.FSM)
	require.NotNil(t, report.FSM.Activation)
	require.NotContains(t, report.Blockers, "snapshot_activation_mismatch")
	encoded, err := json.Marshal(report)
	require.NoError(t, err)
	var wire struct {
		FSM struct {
			Activation struct {
				Group              string `json:"group"`
				Index              string `json:"index"`
				ConfigurationIndex string `json:"configuration_index"`
				Term               string `json:"term"`
			} `json:"activation"`
		} `json:"fsm"`
	}
	require.NoError(t, json.Unmarshal(encoded, &wire))
	require.Equal(t, "9007199254740993", wire.FSM.Activation.Group)
	require.Equal(t, "3", wire.FSM.Activation.Term)
	require.Equal(t, "2", wire.FSM.Activation.Index)
	require.Equal(t, "1", wire.FSM.Activation.ConfigurationIndex)
	replacement := inventoryFixture(t, 2, "")
	require.NoError(t, os.Rename(dbPath, filepath.Join(t.TempDir(), "original")))
	require.NoError(t, os.Rename(filepath.Join(replacement, BootstrapOfflineDataPath), dbPath))
	report = inspectInventoryCopy(t, dir)
	require.Contains(t, report.Blockers, "snapshot_activation_mismatch")

	require.NoError(t, os.Rename(dbPath, filepath.Join(t.TempDir(), "without-activation")))
	st, err = store.NewPebbleStore(dbPath)
	require.NoError(t, err)
	applier = testutil.RequireType[store.RaftEntryApplier](t, st)
	activator = testutil.RequireType[store.MVCCActivationStore](t, st)
	require.NoError(t, applier.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		return activator.StageMVCCActivation(tx, store.MVCCActivation{Group: 1<<53 + 1, Index: 2, Term: 3, ConfigurationIndex: 1, Lineage: [16]byte{3}, EntryDigest: [32]byte{2}})
	}))
	require.NoError(t, st.Close())
	report = inspectInventoryCopy(t, dir)
	require.NotNil(t, report.FSM)
	require.NotNil(t, report.FSM.Activation)
	require.Contains(t, report.Blockers, "snapshot_activation_mismatch")
}

func TestMVCCInventoryActivationConsistencyAtSnapshotCut(t *testing.T) {
	activation := store.OfflineMVCCActivation{Group: 1, Index: 2, Term: 3, EntryDigest: "first"}
	report := MVCCInventory{
		WAL:              &etcd.OfflineMVCCWAL{SnapshotIndex: 2},
		FSM:              &store.OfflineMVCCInventory{AppliedIndex: 2, Activation: &activation},
		snapshotEvidence: &store.OfflineMVCCSnapshotEvidence{},
	}
	require.True(t, report.snapshotActivationMismatch(), "the snapshot omitted an already applied activation")
	report.WAL.SnapshotIndex = 1
	require.False(t, report.snapshotActivationMismatch(), "the activation followed the snapshot")
	report.WAL.SnapshotIndex = 2
	report.snapshotEvidence = nil
	require.False(t, report.snapshotActivationMismatch(), "external snapshots do not carry a destination activation")
	changed := activation
	changed.EntryDigest = "second"
	report.snapshotEvidence = &store.OfflineMVCCSnapshotEvidence{Activation: &changed}
	require.True(t, report.snapshotActivationMismatch(), "the entry digest must also match")
	report.FSM.Activation = nil
	require.True(t, report.snapshotActivationMismatch(), "the local FSM passed the activation index")
	report.FSM.AppliedIndex = 1
	require.False(t, report.snapshotActivationMismatch(), "the selected snapshot activation is newer than the local FSM")
	report.FSM.AppliedIndex = 2
	report.FSM.EncryptedRowsOrRegistry = true
	require.False(t, report.snapshotActivationMismatch(), "encrypted activation evidence is unknown")
	report.FSM.EncryptedRowsOrRegistry = false
	report.FSM.EncryptionCheckpoint = true
	require.False(t, report.snapshotActivationMismatch(), "a checkpoint alone makes the activation evidence unknown")
}

func TestMVCCInventoryClosesStoreAfterInspectionPanic(t *testing.T) {
	dir := inventoryFixture(t, 2, "")
	err := withInventoryData(t.Context(), dir, func(*pebble.DB) error { panic("internal inspection failure") })
	require.ErrorContains(t, err, "could not inspect")
	assertInventoryLockAvailable(t, filepath.Join(dir, BootstrapOfflineDataPath, "LOCK"), true)
	require.NoError(t, withInventoryData(t.Context(), dir, func(*pebble.DB) error { return nil }))
}
