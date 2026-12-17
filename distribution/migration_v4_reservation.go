package distribution

import (
	"context"
	"slices"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// V4ReservationRequest identifies a fresh attempt at an applied catalog cut.
type V4ReservationRequest struct {
	ReadTS, CatalogVersion       uint64
	SourceRouteID, TargetGroupID uint64
	SplitKey                     []byte
	Attempt                      [32]byte
	Groups                       []V4ActivationGroup
	NowMs                        int64
}

// V4ReservationPlan describes one OCC put. Validate ReadKeys at ReadTS when
// committing Key and Value together. The legacy allocator stays fenced.
type V4ReservationPlan struct {
	ReadTS     uint64
	ReadKeys   [][]byte
	Key, Value []byte
	Job        SplitJob
}

// PlanV4Reservation reserves job 1 only on a freshly activated catalog.
// Reservation establishes neither a write-fenced child nor a completed drain.
func (s *CatalogStore) PlanV4Reservation(ctx context.Context, req V4ReservationRequest) (V4ReservationPlan, error) {
	if req.ReadTS == 0 || req.Attempt == ([32]byte{}) {
		return V4ReservationPlan{}, errors.WithStack(ErrCatalogSplitJobConflict)
	}
	snap, err := s.SnapshotAt(ctx, req.ReadTS)
	if err != nil {
		return V4ReservationPlan{}, err
	}
	if snap.Version != req.CatalogVersion {
		return V4ReservationPlan{}, errors.WithStack(ErrCatalogSplitJobConflict)
	}
	_, held, err := s.V4ActivationFenceValue(ctx, snap, req.Groups)
	if err != nil || !held {
		return V4ReservationPlan{}, errors.Join(ErrCatalogSplitJobConflict, err)
	}
	job, err := firstV4ReservationJob(snap, req)
	if err != nil {
		return V4ReservationPlan{}, err
	}
	return s.v4ReservationWrite(ctx, snap, job)
}

func (s *CatalogStore) v4ReservationWrite(ctx context.Context, snap CatalogSnapshot, job SplitJob) (V4ReservationPlan, error) {
	key := CatalogSplitJobKey(job.JobID)
	reads := append(V4ActivationFenceReadKeys(), CatalogRouteKey(job.SourceRouteID), key)
	for _, witness := range [][]byte{CatalogV4PrepareKey(job.JobID), CatalogV4ReadyKey(job.JobID)} {
		if _, err := s.store.GetAt(ctx, witness, snap.ReadTS); !errors.Is(err, store.ErrKeyNotFound) {
			return V4ReservationPlan{}, errors.Join(ErrCatalogSplitJobConflict, err)
		}
		reads = append(reads, witness)
	}
	value, err := EncodeSplitJob(job)
	if err != nil {
		return V4ReservationPlan{}, err
	}
	return V4ReservationPlan{ReadTS: snap.ReadTS, ReadKeys: reads, Job: job, Key: key, Value: value}, nil
}

func firstV4ReservationJob(snap CatalogSnapshot, req V4ReservationRequest) (SplitJob, error) {
	i := slices.IndexFunc(snap.Routes, func(r RouteDescriptor) bool { return r.RouteID == req.SourceRouteID })
	if i < 0 || !slices.ContainsFunc(req.Groups, func(g V4ActivationGroup) bool { return g.Group == req.TargetGroupID }) {
		return SplitJob{}, errors.WithStack(ErrCatalogSplitJobConflict)
	}
	source := snap.Routes[i]
	if source.GroupID == req.TargetGroupID || source.StagedVisibilityActive || !validV4End(source.End) {
		return SplitJob{}, errors.WithStack(ErrCatalogSplitJobConflict)
	}
	job := SplitJob{JobID: 1, SourceRouteID: source.RouteID, SourceGroupID: source.GroupID,
		TargetGroupID: req.TargetGroupID, SplitKey: CloneBytes(req.SplitKey), V4Attempt: req.Attempt,
		Phase: SplitJobPhasePlanned, StartedAtMs: req.NowMs, UpdatedAtMs: req.NowMs}
	if err := validateSplitJobSource(job, source); err != nil {
		return SplitJob{}, err
	}
	if _, err := PlanMigrationV4Manifest(job.SplitKey, source.End); err != nil {
		return SplitJob{}, err
	}
	return job, nil
}
