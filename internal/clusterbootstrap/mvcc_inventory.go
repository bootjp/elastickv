package clusterbootstrap

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const inventoryEncryptionDir = "encryption"

// MVCCInventory describes one stopped local copy. There is deliberately
// no field authorizing startup, deletion, downgrade or rollout.
type MVCCInventory struct {
	Version          int                         `json:"version"`
	Scope            string                      `json:"scope"`
	Blockers         []string                    `json:"blockers"`
	ExternalChecks   []string                    `json:"external_checks"`
	Files            *MVCCInventoryFiles         `json:"files,omitempty"`
	WAL              *etcd.OfflineMVCCWAL        `json:"raft,omitempty"`
	FSM              *store.OfflineMVCCInventory `json:"fsm,omitempty"`
	snapshotEvidence *store.OfflineMVCCSnapshotEvidence
}

type MVCCInventoryFiles struct {
	Declared           bool     `json:"format_marker"`
	IntentFile         bool     `json:"bootstrap_intent"`
	PolicyFile         bool     `json:"bootstrap_policy"`
	Protected          bool     `json:"protected_marker"`
	SignedProofFile    bool     `json:"proof_file"`
	Sidecar            bool     `json:"sidecar"`
	SnapshotGeneration bool     `json:"snapshot_generation"`
	SenderCutover      bool     `json:"sender_cutover"`
	RecoveryReceipt    bool     `json:"wal_receipt"`
	Pending            []string `json:"pending"`
	boundBaseline      bool
	pendingOnly        bool
}

// MarshalJSON omits unverified file indicators in a pending-only report.
func (f MVCCInventoryFiles) MarshalJSON() ([]byte, error) {
	type wireFiles MVCCInventoryFiles
	var wire any = wireFiles(f)
	if f.pendingOnly {
		wire = struct {
			Pending []string `json:"pending"`
		}{Pending: f.Pending}
	}
	data, err := json.Marshal(wire)
	return data, errors.Wrap(err, "marshal inventory files")
}

// InspectStoppedMVCC does not run server initialization or restore. Keep
// errors from the underlying codecs private: some contain user keys.
func InspectStoppedMVCC(ctx context.Context, root string) MVCCInventory {
	report := MVCCInventory{Version: 1, Scope: "stopped_local_copy", Blockers: []string{},
		ExternalChecks: []string{"fleet_and_stopped_replicas", "release_interval", "retained_artifacts", "external_exports", "protection_and_nonce_ledger", "restore_drill"}}
	dir, err := filepath.Abs(root)
	if root == "" || err != nil || filepath.Dir(dir) == dir || !validInventoryTraversal(root) {
		report.block("invalid_directory")
		return report
	}
	if err = bootstrapOfflineCheckDirectory(dir); err != nil || !sameInventoryDirectory(root, dir) {
		report.block("directory_unavailable")
		return report
	}
	if err = checkInventoryTree(dir); err != nil {
		report.block("invalid_group_tree")
		return report
	}
	report.inspectWithOwnership(ctx, dir)
	return report
}

func (r *MVCCInventory) inspectWithOwnership(ctx context.Context, dir string) {
	owner, err := etcd.AcquireOfflineMVCCInventoryOwnership(dir)
	if err != nil {
		if !r.inspectBeforeWALPublication(dir) {
			r.block("directory_or_wal_unavailable")
		}
		return
	}
	r.inspectLocked(ctx, dir, owner)
	if r.WAL != nil && etcd.VerifyOfflineMVCCInventoryOwnership(dir, owner) != nil {
		r.WAL, r.FSM = nil, nil
		r.block("invalid_raft_generation")
	}
	if owner.Close() != nil {
		r.block("release_failed")
	}
}

// Before the first WAL is published there are no segments to lock. Use
// directory ownership to observe pending artifacts without reading store data.
func (r *MVCCInventory) inspectBeforeWALPublication(dir string) bool {
	owner, err := etcd.AcquireRaftDirectoryOwnership(dir)
	if err != nil {
		return false
	}
	defer func() {
		if owner.Close() != nil {
			r.block("release_failed")
		}
	}()
	if !inventoryWALAbsentOrEmpty(dir) {
		return false
	}
	if err := bootstrapOfflineCheckTree(dir); err != nil {
		r.block("invalid_group_tree")
		return true
	}
	r.inspectInventoryFiles(dir)
	pending, err := etcd.HasOfflineMVCCUnpublishedSnapshot(dir)
	if err != nil {
		r.block("directory_unavailable")
		return true
	}
	if pending {
		r.recordPendingSnapshot()
	}
	return r.Files != nil && len(r.Files.Pending) != 0
}

func inventoryWALAbsentOrEmpty(dir string) bool {
	path := filepath.Join(dir, "wal")
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return true
	}
	if err != nil || !info.IsDir() {
		return false
	}
	entries, err := os.ReadDir(path)
	return err == nil && len(entries) == 0
}

func (r *MVCCInventory) inspectStagedSnapshot(dir string) {
	err := etcd.CheckOfflineMVCCSnapshotPublication(dir)
	if errors.Is(err, etcd.ErrOfflineMVCCSnapshotPending) {
		r.recordPendingSnapshot()
	} else if err != nil {
		r.block("directory_unavailable")
	}
}

func (r *MVCCInventory) recordPendingSnapshot() {
	if r.Files == nil {
		r.Files = &MVCCInventoryFiles{pendingOnly: true}
	}
	r.Files.Pending = append(r.Files.Pending, "snapshot")
	r.block("pending_publication")
}

// filepath.Abs removes "component/.." even if component is missing or a
// symlink. Check each directory it would discard before using the result.
func validInventoryTraversal(root string) bool {
	start := 0
	for part := range strings.SplitSeq(root, string(filepath.Separator)) {
		if part == ".." && start > 0 {
			prefix, err := filepath.Abs(root[:start])
			if err != nil || bootstrapOfflineCheckDirectory(prefix) != nil {
				return false
			}
		}
		start += len(part) + 1
	}
	return true
}

func (r *MVCCInventory) block(reason string) {
	if !slices.Contains(r.Blockers, reason) {
		r.Blockers = append(r.Blockers, reason)
	}
}

func (r *MVCCInventory) inspectLocked(ctx context.Context, dir string, owner io.Closer) {
	if err := bootstrapOfflineCheckTree(dir); err != nil {
		r.block("invalid_group_tree")
		return
	}
	if !r.inspectInventoryFiles(dir) || len(r.Files.Pending) > 0 {
		r.inspectStagedSnapshot(dir)
		return
	}
	wal, err := etcd.InspectOfflineMVCCWAL(ctx, dir, owner, func(payload io.Reader, index uint64, external bool) (string, error) {
		return r.inspectSnapshot(ctx, payload, index, external)
	})
	if errors.Is(err, store.ErrInventorySnapshotProtection) {
		r.block("verify_protection")
	}
	if errors.Is(err, store.ErrInventorySnapshotEncryption) {
		r.block("verify_encryption")
		return
	}
	if errors.Is(err, store.ErrInventorySnapshotProtection) {
		return
	}
	if errors.Is(err, etcd.ErrOfflineMVCCSnapshotPending) {
		r.recordPendingSnapshot()
		return
	}
	if err != nil {
		r.block("invalid_raft_generation")
		return
	}
	r.WAL = wal
	r.checkRaft()
	if !r.Files.Declared {
		return
	}
	r.readInventoryFSM(ctx, dir)
}

func (r *MVCCInventory) readInventoryFSM(ctx context.Context, dir string) {
	err := withInventoryData(ctx, dir, func(db *pebble.DB) error {
		var readErr error
		r.FSM, readErr = store.InspectOfflineMVCC(ctx, filepath.Join(dir, BootstrapOfflineDataPath), db, r.WAL.Commit)
		return errors.WithStack(readErr)
	})
	if err != nil {
		r.FSM = nil
		r.block("fsm_unverified")
		return
	}
	r.checkFSM()
	if r.snapshotActivationMismatch() {
		r.block("snapshot_activation_mismatch")
	}
}

func (r *MVCCInventory) snapshotActivationMismatch() bool {
	if r.snapshotEvidence == nil || r.FSM.EncryptedRowsOrRegistry || r.FSM.EncryptionCheckpoint {
		return false
	}
	live, snapshot := r.FSM.Activation, r.snapshotEvidence.Activation
	if snapshot == nil {
		return live != nil && live.Index <= r.WAL.SnapshotIndex
	}
	if live == nil {
		return snapshot.Index <= r.FSM.AppliedIndex
	}
	return *snapshot != *live
}

func (r *MVCCInventory) inspectInventoryFiles(dir string) bool {
	files := &MVCCInventoryFiles{Pending: []string{}}
	validMarker := r.inspectEngineMarker(dir, files)
	if !r.inspectKnownPaths(dir, files) {
		return false
	}
	pending, bound, err := etcd.InspectOfflineMVCCBaselineJournals(dir)
	if err != nil {
		r.block("directory_unavailable")
		return false
	}
	if pending {
		files.Pending = append(files.Pending, "baseline")
	}
	if !validMarker {
		// An invalid engine marker leaves the file inventory unverified.
		// Report only explicit evidence of an interrupted publication.
		if len(files.Pending) != 0 {
			r.Files = &MVCCInventoryFiles{Pending: files.Pending, pendingOnly: true}
			r.block("pending_publication")
		}
		return false
	}
	files.boundBaseline = bound
	r.Files = files
	r.checkFiles(files)
	return true
}

func (r *MVCCInventory) inspectEngineMarker(dir string, files *MVCCInventoryFiles) bool {
	engine := filepath.Join(dir, raftbootstrap.MarkerFile)
	info, err := os.Lstat(engine)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 128 {
		r.block("invalid_engine_marker")
		return false
	}
	raw, err := os.ReadFile(engine)
	marker, parseErr := raftbootstrap.ParseMarker(raw)
	if err != nil || parseErr != nil {
		r.block("invalid_engine_marker")
		return false
	}
	files.Protected = marker == raftbootstrap.MarkerRequired
	return true
}

func (r *MVCCInventory) checkFiles(files *MVCCInventoryFiles) {
	if !files.Declared {
		r.block("v1_or_missing_format")
	}
	if files.Protected || files.SignedProofFile || files.IntentFile || files.PolicyFile || files.boundBaseline {
		r.block("verify_protection")
	}
	if files.Sidecar {
		r.block("verify_encryption")
	}
	if files.hasExternalReceipt() {
		r.block("verify_external_receipt")
	}
	if len(files.Pending) > 0 {
		r.block("pending_publication")
	}
}

func (r *MVCCInventory) inspectKnownPaths(dir string, f *MVCCInventoryFiles) bool {
	for name, field := range map[string]*bool{
		raftbootstrap.IntentFile:                                        &f.IntentFile,
		raftbootstrap.PolicyFile:                                        &f.PolicyFile,
		"fsm.db/ELASTICKV-MVCC-FORMAT":                                  &f.Declared,
		"fsm.db/ELASTICKV-MVCC-PROTECTED-MIGRATION":                     &f.SignedProofFile,
		encryption.SidecarFilename:                                      &f.Sidecar,
		inventoryEncryptionDir + "/" + encryption.SidecarFilename:       &f.Sidecar,
		BootstrapOfflineDataPath + "/" + etcd.FSMSnapshotGenerationFile: &f.SnapshotGeneration,
		"mvcc-sender-cutover.v1":                                        &f.SenderCutover,
		"mvcc-wal.commit":                                               &f.RecoveryReceipt,
	} {
		info, err := os.Lstat(filepath.Join(dir, name))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil || !info.Mode().IsRegular() {
			r.block("invalid_artifact")
			return false
		}
		*field = true
	}
	return r.inspectPendingPaths(dir, f)
}

func (r *MVCCInventory) inspectPendingPaths(dir string, f *MVCCInventoryFiles) bool {
	for _, folder := range []string{".", BootstrapOfflineDataPath, inventoryEncryptionDir} {
		names, err := os.ReadDir(filepath.Join(dir, folder))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			r.block("directory_unavailable")
			return false
		}
		for _, entry := range names {
			name := entry.Name()
			if folder == "." && slices.Contains([]string{"raft.db", "logs.dat", "stable.dat"}, name) {
				r.block("mixed_raft_engine")
				return false
			}
			kind := pendingInventoryPath(folder, name)
			if kind != "" && !slices.Contains(f.Pending, kind) {
				f.Pending = append(f.Pending, kind)
			}
		}
	}
	return true
}

func pendingInventoryPath(folder, name string) string {
	switch folder {
	case BootstrapOfflineDataPath:
		if name == "ELASTICKV-MVCC-BUILD" || strings.HasPrefix(name, ".mvcc-") || (strings.HasPrefix(name, "ELASTICKV-MVCC-") && strings.Contains(name, ".tmp-")) {
			return "migration"
		}
	case inventoryEncryptionDir:
		if name == encryption.SidecarTmpFilename {
			return "encryption"
		}
	default:
		return pendingGroupPath(name)
	}
	return ""
}

func pendingBootstrapPublication(name string) bool {
	if !strings.HasSuffix(name, ".tmp") {
		return false
	}
	for _, file := range []string{raftbootstrap.IntentFile, raftbootstrap.PolicyFile, raftbootstrap.MarkerFile} {
		if strings.HasPrefix(name, "."+file+"-") {
			return true
		}
	}
	return false
}

func pendingGroupPath(name string) string {
	switch {
	case strings.HasPrefix(name, BootstrapOfflineDataPath+"-restore-discard-"):
		// The old backup has already left the rollback selection.
		return ""
	case name == ".mvcc-learner-genesis.json":
		// The published learner keeps its genesis binding across restarts.
		return ""
	case pendingBootstrapPublication(name):
		return "bootstrap"
	case name == encryption.SidecarTmpFilename:
		return "encryption"
	case strings.HasPrefix(name, "etcd-raft-peers.bin.tmp-"):
		return "peer_metadata"
	case pendingGroupWALPublication(name):
		return "wal_or_snapshot"
	default:
		return pendingGroupFSMPath(name)
	}
}

func pendingGroupFSMPath(name string) string {
	switch {
	case name == "fsm.db.restore-tmp", strings.HasPrefix(name, "fsm.db-restore-"):
		return "restore"
	case strings.HasPrefix(name, "fsm.db-startup-replay-"):
		return "replay_stage"
	case strings.HasPrefix(name, "fsm.db-") && name != "fsm.db-startup-replay.json":
		return "fsm_stage"
	default:
		return ""
	}
}

func pendingGroupWALPublication(name string) bool {
	return name == "wal.tmp" || name == "mvcc-wal.prepare" || strings.HasPrefix(name, ".mvcc-") ||
		strings.HasPrefix(name, "mvcc-wal.prepare.tmp-") || strings.HasPrefix(name, "mvcc-wal.commit.tmp-") ||
		strings.HasPrefix(name, "mvcc-sender-cutover.v1.tmp-")
}

func (r *MVCCInventory) checkRaft() {
	if r.WAL.BoundIdentity {
		r.block("verify_protection")
	}
	if r.WAL.SnapshotIndex != 0 && r.WAL.SnapshotFormat != "EKVPBBL2" {
		r.block("legacy_or_unknown_snapshot")
	}
	r.checkSnapshotConfiguration()
	if r.WAL.ExternalOrigin {
		r.block("verify_external_receipt")
	}
	if r.WAL.ConfigurationIndex == 0 {
		r.block("configuration_epoch_unknown")
	}
	if len(r.WAL.Outgoing) != 0 || len(r.WAL.LearnersNext) != 0 {
		r.block("joint_configuration")
	}
}

func (r *MVCCInventory) checkSnapshotConfiguration() {
	snapshot := r.snapshotEvidence
	if snapshot == nil {
		return
	}
	if len(snapshot.ConfigurationMembers) != 0 && !slices.Equal(snapshot.ConfigurationMembers, r.WAL.SnapshotMembers) {
		r.block("snapshot_configuration_members_mismatch")
	}
	if snapshot.ConfigurationIndex != 0 && r.WAL.SnapshotEpoch != 0 && snapshot.ConfigurationIndex != r.WAL.SnapshotEpoch {
		r.block("snapshot_configuration_epoch_mismatch")
	}
}

func (r *MVCCInventory) checkAppliedPosition() {
	switch {
	case r.FSM.AppliedIndex > r.WAL.Commit:
		r.block("fsm_ahead_of_commit")
	case r.FSM.AppliedIndex < r.WAL.SnapshotIndex:
		r.block("snapshot_ahead_of_fsm")
	case r.FSM.AppliedIndex < r.WAL.Commit:
		r.block("replay_required")
	case r.FSM.ConfigurationIndex != 0 && r.WAL.ConfigurationIndex != 0 && r.FSM.ConfigurationIndex != r.WAL.ConfigurationIndex:
		r.block("configuration_epoch_mismatch")
	case !r.matchesConfigurationMembers():
		r.block("configuration_members_mismatch")
	}
}

func (r *MVCCInventory) checkFSM() {
	r.checkAppliedPosition()
	if r.snapshotEvidence != nil && r.FSM.AppliedIndex >= r.WAL.SnapshotIndex &&
		r.snapshotEvidence.VerifyRetainedReclamations(r.FSM.History, r.WAL.SnapshotIndex) != nil {
		r.block("snapshot_reclamation_boundary_mismatch")
	}
	if r.FSM.EncryptionCheckpoint || r.FSM.EncryptedRowsOrRegistry {
		r.block("verify_encryption")
	}
	if r.FSM.ProtectedEvidence {
		r.block("verify_protection")
	}
	if r.FSM.Replay == "pending" {
		r.block("pending_publication")
	}
	if r.hasExternalRestoreEvidence() {
		r.block("verify_external_receipt")
	}
	r.checkHistory(r.FSM.History)
}

func (r *MVCCInventory) hasExternalRestoreEvidence() bool {
	return r.FSM.Activation != nil || (r.FSM.History != nil && r.FSM.History.Rebased) ||
		(r.snapshotEvidence != nil && r.snapshotEvidence.Rebased)
}

func (r *MVCCInventory) checkHistory(h *store.OfflineMVCCHistory) {
	if h == nil {
		r.block("history_unknown")
	} else if h.Held || h.PendingCompaction || h.UnfinishedMigration || h.PendingReclamations != 0 {
		r.block("history_or_export_pending")
	}
}

// Joining acknowledgements precede membership. Compare only applied members.
func (r *MVCCInventory) matchesConfigurationMembers() bool {
	if len(r.FSM.ConfigurationMembers) == 0 {
		return true
	}
	peers := make(map[string]struct{})
	for _, set := range [][]string{r.WAL.Voters, r.WAL.Learners, r.WAL.Outgoing, r.WAL.LearnersNext} {
		for _, id := range set {
			peers[id] = struct{}{}
		}
	}
	if len(peers) != len(r.FSM.ConfigurationMembers) {
		return false
	}
	for _, id := range r.FSM.ConfigurationMembers {
		if _, ok := peers[strconv.FormatUint(id, 10)]; !ok {
			return false
		}
	}
	return true
}

func (r *MVCCInventory) inspectSnapshot(ctx context.Context, payload io.Reader, index uint64, external bool) (string, error) {
	reader := bufio.NewReader(payload)
	_, cutover, cp, readErr := kv.ReadSnapshotHeaderWithCheckpoint(reader)
	if readErr != nil {
		return "", errors.WithStack(readErr)
	}
	if cutover != 0 || cp != (encryption.SnapshotCheckpoint{}) {
		r.block("verify_encryption")
	}
	// Native restore accepts an earlier frozen FSM index and pins it to
	// the Raft snapshot cut. The receiver WAL cannot prove sender effects.
	format, evidence, err := store.InspectMVCCSnapshotEvidence(ctx, reader, 0, index, external)
	if !external && format == "EKVPBBL2" && err == nil {
		r.snapshotEvidence = evidence
	}
	return format, errors.WithStack(err)
}

// Getwd may use a logical PWD. A leading ".." must still resolve from
// the physical working directory used by the kernel.
func sameInventoryDirectory(root, dir string) bool {
	for parent := filepath.Dir(dir); parent != filepath.Dir(parent); parent = filepath.Dir(parent) {
		info, err := os.Lstat(parent)
		if err != nil || !info.IsDir() {
			return false
		}
	}
	requested, err := os.Stat(root)
	if err != nil {
		return false
	}
	resolved, err := os.Stat(dir)
	return err == nil && os.SameFile(requested, resolved)
}

func (f *MVCCInventoryFiles) hasExternalReceipt() bool {
	return f.SenderCutover || f.RecoveryReceipt || f.SnapshotGeneration
}
