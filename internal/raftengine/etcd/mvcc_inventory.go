package etcd

import (
	"context"
	"encoding/hex"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

// ErrOfflineMVCCSnapshotPending means startup can change the snapshot
// selection. Do not identify a recovery boundary for this generation.
var ErrOfflineMVCCSnapshotPending = errors.New("pending offline snapshot publication")

// FSMSnapshotGenerationFile identifies the durable Raft snapshot installation record.
const FSMSnapshotGenerationFile = atomicdir.SnapshotGenerationFile

// OfflineMVCCWAL is an observation, not a verified recovery receipt.
// A zero configuration index means the epoch could not be reconstructed.
type OfflineMVCCWAL struct {
	Term               uint64   `json:"term,string"`
	Commit             uint64   `json:"commit,string"`
	LastIndex          uint64   `json:"last_index,string"`
	FirstSegment       string   `json:"first_segment"`
	LastSegment        string   `json:"last_segment"`
	SnapshotIndex      uint64   `json:"snapshot_index,string"`
	SnapshotTerm       uint64   `json:"snapshot_term,string"`
	SnapshotFormat     string   `json:"snapshot_format"`
	SnapshotMembers    []uint64 `json:"-"`
	SnapshotEpoch      uint64   `json:"-"`
	BaseDigest         string   `json:"base_sha256"`
	CommittedDigest    string   `json:"committed_sha256"`
	PhysicalDigest     string   `json:"wal_sha256"`
	ConfigurationIndex uint64   `json:"configuration_index,string,omitempty"`
	Voters             []string `json:"voters"`
	Learners           []string `json:"learners"`
	Outgoing           []string `json:"outgoing_voters,omitempty"`
	LearnersNext       []string `json:"learners_next,omitempty"`
	AutoLeave          bool     `json:"auto_leave,omitempty"`
	ExternalOrigin     bool     `json:"external_origin"`
	BoundIdentity      bool     `json:"bound_identity"`
}

// InspectOfflineMVCCBaselineJournals observes operations beside the group.
// A retained bound journal requires verification of protected evidence.
func InspectOfflineMVCCBaselineJournals(dir string) (pending, bound bool, err error) {
	parent := filepath.Dir(dir)
	prefix := filepath.Base(dir) + ".baseline-"
	entries, err := os.ReadDir(parent)
	if err != nil {
		return false, false, errors.WithStack(err)
	}
	for _, entry := range entries {
		suffix, match := strings.CutPrefix(entry.Name(), prefix)
		if !match || len(suffix) != 2*len(raftbootstrap.OperationID{}) || suffix != strings.ToLower(suffix) {
			continue
		}
		if _, err := hex.DecodeString(suffix); err != nil {
			continue
		}
		if boundInventoryBaselineJournal(filepath.Join(parent, entry.Name())) {
			bound = true
		} else {
			pending = true
		}
	}
	return pending, bound, nil
}

func boundInventoryBaselineJournal(dir string) bool {
	data, err := readBaselineJournalFile(dir, true)
	if err != nil {
		return false
	}
	journal, err := decodeBaselineJournal(data)
	if err != nil || journal.phase != baselineBound {
		return false
	}
	for _, digest := range [...]raftbootstrap.Digest{
		journal.manifest, journal.source, journal.backup, journal.newWAL,
		journal.preparedAux, journal.preparedData, journal.transformation,
	} {
		if digest == (raftbootstrap.Digest{}) {
			return false
		}
	}
	return true
}

// HasOfflineMVCCUnpublishedSnapshot observes native snapshot artifacts
// in a stopped directory before the first WAL has been published.
func HasOfflineMVCCUnpublishedSnapshot(dir string) (bool, error) {
	err := checkOfflineSnapshotPublication(dir, true)
	if errors.Is(err, ErrOfflineMVCCSnapshotPending) {
		return true, nil
	}
	return false, err
}

// InspectOfflineMVCCWAL uses only the pinned WAL and its matching snapshot.
// The caller retains ownership through the corresponding store inspection.
// The native layer is intentionally unaware of FSM serialization.
func InspectOfflineMVCCWAL(ctx context.Context, dir string, owner io.Closer, classify func(io.Reader, uint64, bool) (string, error)) (*OfflineMVCCWAL, error) {
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	opts := OfflineBaselineOptions{DataDir: dir, Ownership: owner}
	if _, err := verifyOfflineWALOwnership(opts, true); err != nil {
		return nil, err
	}
	if err := CheckOfflineMVCCSnapshotPublication(dir); err != nil {
		return nil, err
	}
	image, err := readInventoryWAL(ctx, filepath.Join(dir, walDirName))
	if err != nil {
		return nil, err
	}
	result, err := inspectInventoryGeneration(ctx, dir, image, classify)
	if err != nil {
		return nil, err
	}
	_, err = verifyOfflineWALOwnership(opts, true)
	return result, err
}

func readInventoryPeerCache(dir string) (_ persistedPeers, exists bool, err error) {
	path := peersFilePath(dir)
	info, err := atomicdir.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return persistedPeers{}, false, nil
	}
	if err != nil || !info.Mode().IsRegular() {
		return persistedPeers{}, false, errors.Join(errors.New("invalid persisted peers file"), err)
	}
	file, err := atomicdir.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return persistedPeers{}, false, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return persistedPeers{}, false, errors.Join(errors.New("persisted peers file changed"), err)
	}
	peers, err := readUniqueInventoryPeers(file)
	return peers, err == nil, err
}

func readUniqueInventoryPeers(input io.Reader) (persistedPeers, error) {
	cache, err := readPersistedPeers(input)
	if err != nil {
		return persistedPeers{}, err
	}
	nodes := make(map[uint64]string, len(cache.Peers))
	identities := make(map[string]struct{}, len(cache.Peers))
	for _, peer := range cache.Peers {
		if err := ensureUniquePeer(peer, nodes, identities); err != nil {
			return persistedPeers{}, errors.Wrap(errClusterMismatch, "duplicate identity in peer cache")
		}
	}
	return cache, nil
}

// The cache cannot establish Raft membership. Compare it with the selected
// cut when native startup cannot replace it with newer WAL snapshot peers.
func validateInventoryPeerCache(dir string, image *baselineWALImage, snapshot *raftpb.Snapshot) error {
	cache, exists, err := readInventoryPeerCache(dir)
	if err != nil || !exists {
		return err
	}
	if cache.Index > image.hardState.GetCommit() {
		return errors.Wrap(errClusterMismatch, "peer cache is ahead of the WAL commit")
	}
	cut := snapshot.GetMetadata().GetIndex()
	if cut == 0 || cache.Index > cut {
		return nil
	}
	peers, err := readWALSnapshotPeers(inventorySnapshotMarker(image, snapshot), snapshot)
	if err != nil {
		return err
	}
	if len(peers) > 0 {
		if cache.Index < cut {
			return nil
		}
		if !matchingInventoryPeers(cache.Peers, peers) {
			return errors.Wrap(errClusterMismatch, "peer cache disagrees with the selected WAL snapshot")
		}
	}
	return validateOpenPeers(*snapshot, cache.Peers, cache, true)
}

// Native startup can override only the configured local endpoint. An offline
// copy has no configured local ID, so at most one address may differ.
func matchingInventoryPeers(cache, peers []Peer) bool {
	byNode := makeSnapshotPeerMap(peers)
	if len(cache) != len(byNode) {
		return false
	}
	addressDifferences := 0
	for _, peer := range cache {
		want, exists := byNode[peer.NodeID]
		if !exists || peer.ID != want.ID || peer.Suffrage != want.Suffrage {
			return false
		}
		if peer.Address != want.Address {
			addressDifferences++
		}
	}
	return addressDifferences <= 1
}

func inspectInventoryGeneration(ctx context.Context, dir string, image *baselineWALImage, classify func(io.Reader, uint64, bool) (string, error)) (*OfflineMVCCWAL, error) {
	snapshot, err := selectInventorySnapshot(ctx, dir, image)
	if err != nil {
		return nil, err
	}
	if err := validateInventoryPeerCache(dir, image, snapshot); err != nil {
		return nil, err
	}
	origin, err := validateInventoryOrigin(ctx, dir, snapshot)
	if err != nil {
		return nil, err
	}
	if err := validateInventorySegmentStart(image, snapshot); err != nil {
		return nil, err
	}
	format := "none"
	base, err := digestMVCCWALBaseWithProbe(ctx, dir, image.metadata, snapshot, func(payload io.Reader) error {
		index := snapshot.GetMetadata().GetIndex()
		if index == 0 {
			return nil
		}
		if classify == nil {
			return errors.New("inventory snapshot classifier required")
		}
		var readErr error
		format, readErr = classify(payload, index, origin != nil && origin.Index == index)
		return readErr
	})
	if err != nil {
		return nil, err
	}
	result, err := inspectWALGeneration(ctx, image, snapshot, base)
	if err != nil {
		return nil, err
	}
	result.SnapshotFormat = format
	result.SnapshotMembers = namespaceApplyMembers(confStateValue(snapshot.GetMetadata().GetConfState()))
	result.ExternalOrigin = origin != nil
	return result, nil
}

// The native loader consults the last matching filename first. Require
// that order to agree with the highest WAL-backed index used by offline
// recovery. A second filename for a valid body must not mask another cut.
func selectInventorySnapshot(ctx context.Context, dir string, image *baselineWALImage) (*raftpb.Snapshot, error) {
	var unmatched uint64
	selected := &raftpb.Snapshot{}
	err := walkBaselineSnapshots(ctx, dir, image, func(name string, candidate *raftpb.Snapshot, matches bool) error {
		meta := candidate.GetMetadata()
		if meta.GetTerm() == 0 || meta.GetIndex() == 0 || name != raftSnapshotFileName(candidate) {
			return errors.New("snapshot filename and metadata disagree")
		}
		if !matches {
			unmatched = max(unmatched, meta.GetIndex())
			return nil
		}
		if meta.GetIndex() <= selected.GetMetadata().GetIndex() {
			return errors.New("ambiguous snapshot selection order")
		}
		selected = candidate
		return nil
	})
	if err != nil {
		return nil, err
	}
	if unmatched != 0 && unmatched >= selected.GetMetadata().GetIndex() {
		return nil, ErrOfflineMVCCSnapshotPending
	}
	if err := validateInventorySelectedSnapshot(ctx, dir, image, selected); err != nil {
		return nil, err
	}
	return selected, nil
}

func validateInventorySelectedSnapshot(ctx context.Context, dir string, image *baselineWALImage, selected *raftpb.Snapshot) error {
	if selected.GetMetadata().GetIndex() == 0 && inventorySnapshotMarkersSuperseded(image) {
		return nil
	}
	return validateSelectedBaselineSnapshot(ctx, dir, image, selected)
}

// A previous native restart can discard an uncommitted snapshot without
// deleting its WAL marker. Accept only markers superseded by a committed
// entry at the same index in a newer term. The WAL must still replay from zero.
func inventorySnapshotMarkersSuperseded(image *baselineWALImage) bool {
	if image.inventory == nil {
		return false
	}
	for _, marker := range image.snapshots {
		index := marker.GetIndex()
		if index == 0 {
			continue
		}
		record, found := image.inventory.snapshotRecords[marker]
		entry := image.entries[index]
		if !found || record.commit >= index || index > image.hardState.GetCommit() ||
			image.inventory.replacements[index] <= record.entries || entry.GetTerm() <= marker.GetTerm() {
			return false
		}
	}
	return true
}

func inspectWALGeneration(ctx context.Context, image *baselineWALImage, snapshot *raftpb.Snapshot, base [32]byte) (*OfflineMVCCWAL, error) {
	commit := image.hardState.GetCommit()
	if commit == 0 || commit == math.MaxUint64 || snapshot.GetMetadata().GetIndex() > commit {
		return nil, errors.New("invalid stopped WAL commit")
	}
	meta := snapshot.GetMetadata()
	if err := validateInventoryMarker(image, snapshot); err != nil {
		return nil, err
	}
	// Read membership before boundaryFromWALImage retains only the suffix
	// after the snapshot. The prefix can prove the configuration index.
	state, index, snapshotEpoch, err := inventoryConfiguration(image, snapshot)
	if err != nil || len(state.GetVoters()) == 0 {
		return nil, errors.Join(errors.New("missing committed membership"), err)
	}
	hash, _, err := boundaryFromWALImage(ctx, image, meta.GetIndex(), meta.GetTerm(), base, mvccWALCommittedHash{}, nil)
	if err != nil {
		return nil, err
	}
	b := hash.boundary
	return &OfflineMVCCWAL{
		Term: b.Term, Commit: b.Commit, LastIndex: b.Last, FirstSegment: b.FirstSegment, LastSegment: b.LastSegment,
		SnapshotIndex: b.SnapshotIndex, SnapshotTerm: b.SnapshotTerm, BaseDigest: hex.EncodeToString(b.BaseDigest[:]),
		CommittedDigest: hex.EncodeToString(b.Committed[:]), PhysicalDigest: hex.EncodeToString(b.Physical[:]),
		ConfigurationIndex: index, SnapshotEpoch: snapshotEpoch, Voters: inventoryIDs(state.Voters), Learners: inventoryIDs(state.Learners),
		Outgoing: inventoryIDs(state.VotersOutgoing), LearnersNext: inventoryIDs(state.LearnersNext), AutoLeave: state.GetAutoLeave(),
		BoundIdentity: verifyWALIdentity(image.metadata, nil) != nil,
	}, nil
}

// Inventory must never replay the startup cleanup sequence. A backup
// beside a replacement can be selected instead of the replacement on the
// next boot. Omit the boundary even when the visible .snap is valid.
func validateInventoryOrigin(ctx context.Context, dir string, snapshot *raftpb.Snapshot) (*externalRestoreOrigin, error) {
	if err := checkInventoryPayloads(dir, snapshot); err != nil {
		return nil, err
	}
	marker, err := readExternalRestoreOrigin(dir)
	if err != nil || marker == nil {
		return nil, err
	}
	meta := snapshot.GetMetadata()
	if meta.GetIndex() < marker.Index || meta.GetTerm() < marker.Term {
		return nil, ErrExternalSnapshotRestoreOrigin
	}
	if err := validateInventoryToken(ctx, dir, snapshot, marker); err != nil {
		return nil, err
	}
	if !marker.Completed {
		return nil, ErrOfflineMVCCSnapshotPending
	}
	return marker, nil
}

func validateInventoryToken(ctx context.Context, dir string, snapshot *raftpb.Snapshot, marker *externalRestoreOrigin) error {
	meta := snapshot.GetMetadata()
	token, err := decodeSnapshotToken(snapshot.Data)
	if err != nil || token.Index != meta.GetIndex() {
		return ErrExternalSnapshotRestoreOrigin
	}
	// A later native generation is checked by the full inventory payload scan.
	if token.Index > marker.Index {
		return nil
	}
	if !marker.matchesSnapshot(*snapshot, token) {
		return ErrExternalSnapshotRestoreOrigin
	}
	return verifyInventoryOriginPayload(ctx, dir, token, marker)
}

func verifyInventoryOriginPayload(ctx context.Context, dir string, token snapshotToken, marker *externalRestoreOrigin) error {
	f, err := os.Open(fsmSnapPath(filepath.Join(dir, fsmSnapDirName), token.Index))
	if err != nil {
		return errors.WithStack(err)
	}
	defer f.Close()
	digest, _, err := verifiedExternalRestorePayloadContext(ctx, f, token.CRC32C)
	if err != nil {
		return err
	}
	if digest != marker.PayloadSHA256 {
		return ErrExternalSnapshotRestoreOrigin
	}
	return nil
}

// CheckOfflineMVCCSnapshotPublication detects unfinished snapshot files by name.
func CheckOfflineMVCCSnapshotPublication(dir string) error {
	return checkOfflineSnapshotPublication(dir, false)
}

func checkOfflineSnapshotPublication(dir string, beforeWAL bool) error {
	for _, folder := range []string{".", snapDirName, fsmSnapDirName} {
		entries, err := os.ReadDir(filepath.Join(dir, folder))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return errors.WithStack(err)
		}
		if hasUnpublishedSnapshotFile(folder, entries, beforeWAL && folder != ".") {
			return ErrOfflineMVCCSnapshotPending
		}
	}
	return nil
}

func hasUnpublishedSnapshotFile(folder string, entries []os.DirEntry, unbound bool) bool {
	for _, entry := range entries {
		// A completed restart cache is optional. Inventory still reads the
		// full snapshot and never relies on this digest.
		if folder == fsmSnapDirName && entry.Name() == restartHeaderFile && entry.Type().IsRegular() {
			continue
		}
		// Without a WAL, a complete snapshot has no published generation.
		if unbound || pendingInventorySnapshot(folder, entry.Name()) {
			return true
		}
	}
	return false
}

func pendingInventorySnapshot(folder, name string) bool {
	switch folder {
	case snapDirName:
		// Includes .normalize-backup, .raft-snap-stage-* and .broken.
		return !validPipelineSnapshotName(name)
	case fsmSnapDirName:
		// Match only a canonical complete .fsm. Includes spools and
		// unfinished .fsm.tmp files in the pending set.
		index, err := strconv.ParseUint(strings.TrimSuffix(name, fsmFileExt), 16, 64)
		return err != nil || index == 0 || name != fsmSnapPath("", index)
	default:
		return strings.HasPrefix(name, strings.TrimSuffix(snapshotSpoolPattern, "*"))
	}
}

func validateInventoryMarker(image *baselineWALImage, snapshot *raftpb.Snapshot) error {
	meta := snapshot.GetMetadata()
	index, term := meta.GetIndex(), meta.GetTerm()
	if index == 0 {
		return nil
	}
	if term == 0 || term > image.hardState.GetTerm() {
		return errors.New("snapshot term outside hard state")
	}
	marker := inventorySnapshotMarker(image, snapshot)
	if marker == nil {
		return errors.New("snapshot marker missing")
	}
	if err := validateInventoryMarkerPrefix(image, marker); err != nil {
		return err
	}
	return validateInventorySnapshotEvidence(marker, snapshot)
}

// Match the most recent WAL marker, as loadPersistedSnapshotMarker does.
func inventorySnapshotMarker(image *baselineWALImage, snapshot *raftpb.Snapshot) *walpb.Snapshot {
	meta := snapshot.GetMetadata()
	for _, marker := range slices.Backward(image.snapshots) {
		if marker.GetIndex() == meta.GetIndex() && marker.GetTerm() == meta.GetTerm() {
			return marker
		}
	}
	return nil
}

func inventoryCutTermMatches(image *baselineWALImage, index, term uint64) bool {
	entry := image.entries[index]
	return entry == nil || entry.GetTerm() == term
}

// A received snapshot may replace a suffix that had never committed on
// this replica. The term at the cut is a constraint only for retained
// committed entries.
func validateInventoryMarkerPrefix(image *baselineWALImage, marker *walpb.Snapshot) error {
	index, term := marker.GetIndex(), marker.GetTerm()
	if image.inventory != nil {
		if record, found := image.inventory.snapshotRecords[marker]; found && record.commit < index {
			return validateInventoryPrefixTerms(image, record.commit, term)
		}
	}
	if !inventoryCutTermMatches(image, index, term) {
		return errors.New("snapshot term differs from retained entry")
	}
	return validateInventoryPrefixTerms(image, index, term)
}

func validateInventoryPrefixTerms(image *baselineWALImage, index, term uint64) error {
	// The recovery boundary validates only the suffix. Check the surviving
	// prefix in log order, after WAL overwrites have been resolved.
	var previous uint64
	for _, i := range image.entryIndexes {
		if i > index {
			break
		}
		current := image.entries[i].GetTerm()
		if current == 0 || current < previous || current > term {
			return errors.New("invalid retained WAL prefix term")
		}
		previous = current
	}
	return nil
}

func validateInventorySnapshotEvidence(marker *walpb.Snapshot, snapshot *raftpb.Snapshot) error {
	meta := snapshot.GetMetadata()
	if marker.ConfState != nil && !baselineSameConfState(marker.ConfState, meta.GetConfState()) {
		return errors.New("latest WAL marker and snapshot membership differ")
	}
	if _, err := readSnapshotAddressUpdates(meta); err != nil {
		return err
	}
	if err := validateWALSnapshotAddressUpdates(marker, meta); err != nil {
		return err
	}
	// Received snapshots can bind the payload digest in the peer extension.
	// Use the startup decoder only for validation. Membership comes from Raft.
	_, err := readWALSnapshotPeers(marker, snapshot)
	return err
}

// EnterJoint panics on unknown transitions and formats the entire change.
// Check the decoded enum before replaying either side of the snapshot.
func validateInventoryTransitions(image *baselineWALImage) error {
	for i, entry := range image.entries {
		if i > image.hardState.GetCommit() || entry.GetType() != raftpb.EntryConfChangeV2 {
			continue
		}
		change, err := baselineConfChange(entry)
		if err != nil {
			return err
		}
		switch change.GetTransition() {
		case raftpb.ConfChangeTransitionAuto, raftpb.ConfChangeTransitionJointImplicit, raftpb.ConfChangeTransitionJointExplicit:
		default:
			return errors.New("unknown configuration transition")
		}
	}
	return nil
}

// If the prefix was compacted and no committed change follows the
// snapshot, its ConfState is still observable. Do not claim its index.
// The stricter bootstrap check continues to require an independent epoch.
func inventoryConfiguration(image *baselineWALImage, snapshot *raftpb.Snapshot) (*raftpb.ConfState, uint64, uint64, error) {
	if err := validateInventoryTransitions(image); err != nil {
		return nil, 0, 0, err
	}
	meta := snapshot.GetMetadata()
	if meta.GetIndex() == 0 {
		state, index, err := baselineReplayedConfiguration(image, snapshot, BaselineStoreProof{})
		return state, index, 0, err
	}
	snapshotProgress, err := inventorySnapshotMembership(image, meta.GetConfState())
	if err != nil {
		return nil, 0, 0, err
	}
	var snapshotEpoch uint64
	// A term match at the snapshot cut anchors contiguous retained entries,
	// even if WAL compaction removed the beginning of the log.
	if inventoryCutTermMatches(image, meta.GetIndex(), meta.GetTerm()) {
		if inventoryHasPrefix(image, meta.GetIndex()) {
			snapshotEpoch, err = baselineFullPrefixConfiguration(image, snapshot)
		} else {
			snapshotEpoch, err = inventoryRetainedSnapshotEpoch(image, meta.GetIndex())
		}
		if err != nil {
			return nil, 0, 0, err
		}
	}
	current, err := baselineReplayConfigurationTail(image, snapshot, snapshotProgress, snapshotEpoch)
	return snapshotProgress.ConfState(), current, snapshotEpoch, err
}

func inventoryRetainedSnapshotEpoch(image *baselineWALImage, cut uint64) (uint64, error) {
	for index := cut; index != 0; index-- {
		entry := image.entries[index]
		if entry == nil {
			break
		}
		change, err := baselineConfChange(entry)
		if err != nil {
			return 0, err
		}
		if change != nil {
			return index, nil
		}
	}
	return 0, nil
}

func inventorySnapshotMembership(image *baselineWALImage, state *raftpb.ConfState) (*tracker.ProgressTracker, error) {
	if state == nil {
		return nil, errors.New("missing snapshot membership")
	}
	p := tracker.MakeProgressTracker(baselineTrackerInflight, 0)
	config, progress, err := confchange.Restore(confchange.Changer{Tracker: p, LastIndex: image.lastIndex()}, state)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	p.Config, p.Progress = config, progress
	restored := p.ConfState()
	if err := state.Equivalent(restored); err != nil {
		return nil, errors.WithStack(err)
	}
	return &p, nil
}

func inventoryIDs(ids []uint64) []string {
	out := make([]string, 0, len(ids))
	for _, id := range slices.Sorted(slices.Values(ids)) {
		out = append(out, strconv.FormatUint(id, 10))
	}
	return out
}

// Receiving a snapshot can leave the old local log in place with a gap
// before the new cut. Only a complete prefix establishes its original epoch.
func inventoryHasPrefix(image *baselineWALImage, cut uint64) bool {
	start := uint64(1)
	if image.genesis != nil {
		start = 2
	}
	for i := start; i <= cut; i++ {
		if image.entries[i] == nil {
			return false
		}
	}
	return true
}

// The side file is renamed before the Raft snapshot is published. Older
// retained payloads can be independent of the selected generation.
func checkInventoryPayloads(dir string, snapshot *raftpb.Snapshot) error {
	entries, err := os.ReadDir(filepath.Join(dir, fsmSnapDirName))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	cut := snapshot.GetMetadata().GetIndex()
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), fsmFileExt) {
			continue
		}
		index, err := strconv.ParseUint(strings.TrimSuffix(entry.Name(), fsmFileExt), 16, 64)
		if err != nil || index > cut || (index == cut && !isSnapshotToken(snapshot.GetData())) {
			return ErrOfflineMVCCSnapshotPending
		}
	}
	return nil
}
