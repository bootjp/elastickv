package etcd

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

// ErrOfflineMVCCSnapshotPending means startup can change the snapshot
// selection. Do not identify a recovery boundary for this generation.
var ErrOfflineMVCCSnapshotPending = errors.New("pending offline snapshot publication")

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
	BaseDigest         string   `json:"base_sha256"`
	CommittedDigest    string   `json:"committed_sha256"`
	PhysicalDigest     string   `json:"wal_sha256"`
	ConfigurationIndex uint64   `json:"configuration_index,string,omitempty"`
	Voters             []string `json:"voters"`
	Learners           []string `json:"learners"`
	Outgoing           []string `json:"outgoing_voters,omitempty"`
	LearnersNext       []string `json:"learners_next,omitempty"`
	ExternalOrigin     bool     `json:"external_origin"`
	BoundIdentity      bool     `json:"bound_identity"`
}

// InspectOfflineMVCCWAL uses only the pinned WAL and its matching snapshot.
// The caller retains ownership through the corresponding store inspection.
// The native layer is intentionally unaware of FSM serialization.
func InspectOfflineMVCCWAL(ctx context.Context, dir string, owner io.Closer, classify func(io.Reader, uint64, uint64, uint64, bool) (string, error)) (*OfflineMVCCWAL, error) {
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	opts := OfflineBaselineOptions{DataDir: dir, Ownership: owner}
	if _, err := verifyOfflineWALOwnership(opts, true); err != nil {
		return nil, err
	}
	if err := checkInventorySnapshotFiles(dir); err != nil {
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

func inspectInventoryGeneration(ctx context.Context, dir string, image *baselineWALImage, classify func(io.Reader, uint64, uint64, uint64, bool) (string, error)) (*OfflineMVCCWAL, error) {
	snapshot, err := selectInventorySnapshot(dir, image)
	if err != nil {
		return nil, err
	}
	origin, err := validateInventoryOrigin(dir, snapshot)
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
		minimum, watermark := inventorySnapshotBounds(image, index)
		format, readErr = classify(payload, minimum, index, watermark, origin != nil && origin.Index == index)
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
	result.ExternalOrigin = origin != nil
	return result, nil
}

// The native loader consults the last matching filename first. Require
// that order to agree with the highest WAL-backed index used by offline
// recovery. A second filename for a valid body must not mask another cut.
func selectInventorySnapshot(dir string, image *baselineWALImage) (*raftpb.Snapshot, error) {
	var unmatched uint64
	selected := &raftpb.Snapshot{}
	err := walkBaselineSnapshots(dir, image, func(name string, candidate *raftpb.Snapshot, matches bool) error {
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
	if err := validateSelectedBaselineSnapshot(dir, image, selected); err != nil {
		return nil, err
	}
	return selected, nil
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
	state, index, err := inventoryConfiguration(image, snapshot)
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
		ConfigurationIndex: index, Voters: inventoryIDs(state.Voters), Learners: inventoryIDs(state.Learners),
		Outgoing: inventoryIDs(state.VotersOutgoing), LearnersNext: inventoryIDs(state.LearnersNext),
		BoundIdentity: verifyWALIdentity(image.metadata, nil) != nil,
	}, nil
}

// Inventory must never replay the startup cleanup sequence. A backup
// beside a replacement can be selected instead of the replacement on the
// next boot. Omit the boundary even when the visible .snap is valid.
func validateInventoryOrigin(dir string, snapshot *raftpb.Snapshot) (*externalRestoreOrigin, error) {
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
	if err := validateInventoryToken(dir, snapshot, marker); err != nil {
		return nil, err
	}
	if !marker.Completed {
		return nil, ErrOfflineMVCCSnapshotPending
	}
	return marker, nil
}

func validateInventoryToken(dir string, snapshot *raftpb.Snapshot, marker *externalRestoreOrigin) error {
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
	return verifyInventoryOriginPayload(dir, token, marker)
}

func verifyInventoryOriginPayload(dir string, token snapshotToken, marker *externalRestoreOrigin) error {
	f, err := os.Open(fsmSnapPath(filepath.Join(dir, fsmSnapDirName), token.Index))
	if err != nil {
		return errors.WithStack(err)
	}
	defer f.Close()
	digest, _, err := verifiedExternalRestorePayload(f, token.CRC32C)
	if err != nil {
		return err
	}
	if digest != marker.PayloadSHA256 {
		return ErrExternalSnapshotRestoreOrigin
	}
	return nil
}

func checkInventorySnapshotFiles(dir string) error {
	for _, folder := range []string{".", snapDirName, fsmSnapDirName} {
		entries, err := os.ReadDir(filepath.Join(dir, folder))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return errors.WithStack(err)
		}
		for _, entry := range entries {
			// A completed restart cache is optional. Inventory still reads
			// the full snapshot and never relies on this digest.
			if folder == fsmSnapDirName && entry.Name() == restartHeaderFile && entry.Type().IsRegular() {
				continue
			}
			if pendingInventorySnapshot(folder, entry.Name()) {
				return ErrOfflineMVCCSnapshotPending
			}
		}
	}
	return nil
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
	if err := validateInventoryPrefixTerms(image, index, term); err != nil {
		return err
	}
	// Match the most recent WAL marker, as loadPersistedSnapshotMarker
	// does, and check the route and enrollment fences before reporting it.
	for _, marker := range slices.Backward(image.snapshots) {
		if marker.GetIndex() == index && marker.GetTerm() == term {
			if !inventoryCutTermMatches(image, index, term) && !snapshotReplacesUncommittedEntry(image, marker) {
				return errors.New("snapshot term differs from retained entry")
			}
			return validateInventorySnapshotEvidence(marker, snapshot)
		}
	}
	return errors.New("snapshot marker missing")
}

func inventoryCutTermMatches(image *baselineWALImage, index, term uint64) bool {
	entry := image.entries[index]
	return entry == nil || entry.GetTerm() == term
}

// A received snapshot can replace an older entry at an uncommitted cut.
// A local snapshot of committed history must still match the retained term.
func snapshotReplacesUncommittedEntry(image *baselineWALImage, marker *walpb.Snapshot) bool {
	if image.inventory == nil {
		return false
	}
	priorCommit, found := image.inventory.snapshotPriorCommit[marker]
	return found && marker.GetIndex() > priorCommit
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
func inventoryConfiguration(image *baselineWALImage, snapshot *raftpb.Snapshot) (*raftpb.ConfState, uint64, error) {
	if err := validateInventoryTransitions(image); err != nil {
		return nil, 0, err
	}
	meta := snapshot.GetMetadata()
	if meta.GetIndex() == 0 {
		return baselineReplayedConfiguration(image, snapshot, BaselineStoreProof{})
	}
	state, err := inventorySnapshotMembership(image, meta.GetConfState())
	if err != nil {
		return nil, 0, err
	}
	// A conflicting entry at the cut makes the retained history unsuitable
	// for proving the configuration epoch of the received snapshot.
	retained := inventoryCutTermMatches(image, meta.GetIndex(), meta.GetTerm()) && inventoryHasPrefix(image, meta.GetIndex())
	tailChange := baselineTailChangesConfiguration(image, meta.GetIndex())
	// Bootstrap can derive the epoch from the tail alone. Inventory must
	// also check the snapshot against any complete retained history.
	if retained && tailChange {
		if _, err := baselineFullPrefixConfiguration(image, snapshot); err != nil {
			return nil, 0, err
		}
	}
	if retained || tailChange {
		return baselineReplayedConfiguration(image, snapshot, BaselineStoreProof{})
	}
	return state, 0, nil
}

func inventorySnapshotMembership(image *baselineWALImage, state *raftpb.ConfState) (*raftpb.ConfState, error) {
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
	return restored, nil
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

// The frozen store image can predate the pin performed at snapshot
// publication. A received or compacted snapshot can lack the original
// entries at its cut. In that case use the native storage validation range.
func inventorySnapshotBounds(image *baselineWALImage, index uint64) (minimum, watermark uint64) {
	for index > 0 {
		entry := image.entries[index]
		if entry == nil {
			return 0, watermark
		}
		if entry.GetType() != raftpb.EntryNormal {
			break
		}
		ts, canLag := inventorySnapshotIndexCanLag(entry.Data)
		if !canLag {
			break
		}
		watermark = max(watermark, ts)
		index--
	}
	return index, watermark
}

func inventorySnapshotIndexCanLag(data []byte) (watermark uint64, canLag bool) {
	if len(data) == 0 {
		return 0, true
	}
	_, payload, valid := decodeProposalEnvelope(data)
	if !valid {
		return 0, false
	}
	if raftengine.IsHLCLeaseFrame(payload) {
		return 0, true
	}
	// A read-watermark entry can be a no-op when the frozen FSM has
	// already reached its target. Check the snapshot header for that proof.
	if len(payload) != 9 || payload[0] != raftengine.ReadWatermarkAdvanceTag {
		return 0, false
	}
	ts := binary.BigEndian.Uint64(payload[1:])
	return ts, ts != 0 && ts != math.MaxUint64
}
