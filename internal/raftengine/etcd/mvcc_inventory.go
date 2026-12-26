package etcd

import (
	"context"
	"encoding/hex"
	"io"
	"math"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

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
	image, err := readActiveMVCCWAL(filepath.Join(dir, walDirName), "")
	if err != nil {
		return nil, err
	}
	snapshot, err := selectBaselineSnapshot(dir, image)
	if err != nil {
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
	_, err = verifyBaselineOwnership(opts)
	return result, err
}

func inspectWALGeneration(ctx context.Context, image *baselineWALImage, snapshot *raftpb.Snapshot, base [32]byte) (*OfflineMVCCWAL, error) {
	commit := image.hardState.GetCommit()
	if commit == 0 || commit == math.MaxUint64 || snapshot.GetMetadata().GetIndex() > commit {
		return nil, errors.New("invalid stopped WAL commit")
	}
	meta := snapshot.GetMetadata()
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
