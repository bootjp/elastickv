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

	"github.com/cockroachdb/errors"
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
	BoundIdentity      bool     `json:"bound_identity"`
}

// InspectOfflineMVCCWAL uses only the pinned WAL and its matching snapshot.
// The caller retains ownership through the corresponding store inspection.
// The native layer is intentionally unaware of FSM serialization.
func InspectOfflineMVCCWAL(ctx context.Context, dir string, owner io.Closer, classify func(io.Reader, uint64) (string, error)) (*OfflineMVCCWAL, error) {
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	opts := OfflineBaselineOptions{DataDir: dir, Ownership: owner}
	if _, err := verifyBaselineOwnership(opts); err != nil {
		return nil, err
	}
	if err := checkInventorySnapshotFiles(dir); err != nil {
		return nil, err
	}
	image, err := readActiveMVCCWAL(filepath.Join(dir, walDirName), "")
	if err != nil {
		return nil, err
	}
	result, err := inspectInventoryGeneration(ctx, dir, image, classify)
	if err != nil {
		return nil, err
	}
	_, err = verifyBaselineOwnership(opts)
	return result, err
}

func inspectInventoryGeneration(ctx context.Context, dir string, image *baselineWALImage, classify func(io.Reader, uint64) (string, error)) (*OfflineMVCCWAL, error) {
	snapshot, err := selectBaselineSnapshot(dir, image)
	if err != nil {
		return nil, err
	}
	if snapshot.GetMetadata().GetIndex() != 0 {
		if err := baselineRegularFile(filepath.Join(dir, snapDirName, raftSnapshotFileName(snapshot))); err != nil {
			return nil, err
		}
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
		format, readErr = classify(payload, index)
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
	return result, nil
}

func inspectWALGeneration(ctx context.Context, image *baselineWALImage, snapshot *raftpb.Snapshot, base [32]byte) (*OfflineMVCCWAL, error) {
	commit := image.hardState.GetCommit()
	if commit == 0 || commit == math.MaxUint64 || snapshot.GetMetadata().GetIndex() > commit {
		return nil, errors.New("invalid stopped WAL commit")
	}
	meta := snapshot.GetMetadata()
	if err := validateInventoryMarker(image, meta); err != nil {
		return nil, err
	}
	hash, _, err := boundaryFromWALImage(ctx, image, meta.GetIndex(), meta.GetTerm(), base, mvccWALCommittedHash{})
	if err != nil {
		return nil, err
	}
	state, index, err := inventoryConfiguration(image, snapshot)
	if err != nil || len(state.GetVoters()) == 0 {
		return nil, errors.Join(errors.New("missing committed membership"), err)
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

func validateInventoryMarker(image *baselineWALImage, meta *raftpb.SnapshotMetadata) error {
	index, term := meta.GetIndex(), meta.GetTerm()
	if index == 0 {
		return nil
	}
	if term == 0 || term > image.hardState.GetTerm() {
		return errors.New("snapshot term outside hard state")
	}
	if entry := image.entries[index]; entry != nil && entry.GetTerm() != term {
		return errors.New("snapshot term differs from retained entry")
	}
	// Match the most recent WAL marker, as loadPersistedSnapshotMarker
	// does, and check the route and enrollment fences before reporting it.
	for _, marker := range slices.Backward(image.snapshots) {
		if marker.GetIndex() == index && marker.GetTerm() == term {
			if _, err := readSnapshotAddressUpdates(meta); err != nil {
				return err
			}
			return validateWALSnapshotAddressUpdates(marker, meta)
		}
	}
	return errors.New("snapshot marker missing")
}

// If the prefix was compacted and no committed change follows the
// snapshot, its ConfState is still observable. Do not claim its index.
// The stricter bootstrap check continues to require an independent epoch.
func inventoryConfiguration(image *baselineWALImage, snapshot *raftpb.Snapshot) (*raftpb.ConfState, uint64, error) {
	meta := snapshot.GetMetadata()
	if meta.GetIndex() == 0 || image.entries[1] != nil || image.genesis != nil || baselineTailChangesConfiguration(image, meta.GetIndex()) {
		return baselineReplayedConfiguration(image, snapshot, BaselineStoreProof{})
	}
	state := meta.GetConfState()
	if state == nil {
		return nil, 0, errors.New("missing snapshot membership")
	}
	p := tracker.MakeProgressTracker(baselineTrackerInflight, 0)
	config, progress, err := confchange.Restore(confchange.Changer{Tracker: p, LastIndex: image.lastIndex()}, state)
	if err != nil {
		return nil, 0, errors.WithStack(err)
	}
	p.Config, p.Progress = config, progress
	return p.ConfState(), 0, nil
}

func inventoryIDs(ids []uint64) []string {
	out := make([]string, 0, len(ids))
	for _, id := range slices.Sorted(slices.Values(ids)) {
		out = append(out, strconv.FormatUint(id, 10))
	}
	return out
}
