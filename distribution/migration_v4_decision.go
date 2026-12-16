package distribution

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const v4PreparePrefix = catalogMetaPrefix + "v4-prepare|"

func IsCatalogV4PrepareKey(key []byte) bool {
	return bytes.HasPrefix(key, []byte(v4PreparePrefix))
}

func CatalogV4PreparePrefixIntersects(prefix []byte) bool {
	return IsCatalogV4PrepareKey(prefix) || bytes.HasPrefix([]byte(v4PreparePrefix), prefix)
}

// Keep the decision separate from the v1 job codec: an older job writer
// would otherwise silently discard the new field when updating progress.
func CatalogV4PrepareKey(job uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(v4PreparePrefix), job)
}

// V4PrepareCut is a read set for an OCC transaction, not permission to
// publish staged data. Committing the pair must validate all four keys.
type V4PrepareCut struct {
	ReadTS   uint64
	Job      SplitJob
	Route    RouteDescriptor
	Decision *store.V4PrepareDecision
}

func (c V4PrepareCut) ReadKeys() [][]byte {
	return [][]byte{CatalogVersionKey(), CatalogSplitJobKey(c.Job.JobID), CatalogRouteKey(c.Route.RouteID), CatalogV4PrepareKey(c.Job.JobID)}
}

// ReadV4PrepareCutAt reads only live jobs at the caller's applied catalog cut.
func (s *CatalogStore) ReadV4PrepareCutAt(ctx context.Context, jobID, ts uint64) (V4PrepareCut, error) {
	if err := ensureCatalogStore(s); err != nil {
		return V4PrepareCut{}, err
	}
	job, found, err := s.liveSplitJobAt(ctx, jobID, ts)
	if err != nil || !found || ts == 0 {
		return V4PrepareCut{}, errors.Join(ErrCatalogSplitJobConflict, err)
	}
	return s.readFencedV4Job(ctx, job, ts)
}

// SplitJobUpdateReadKeys fences abandonment against concurrent PREPARE.
func (s *CatalogStore) SplitJobUpdateReadKeys(ctx context.Context, expected, next SplitJob, ts uint64) ([][]byte, error) {
	if expected.JobID != next.JobID || expected.V4Attempt != next.V4Attempt {
		return nil, errors.WithStack(ErrCatalogSplitJobConflict)
	}
	keys := [][]byte{CatalogSplitJobKey(expected.JobID)}
	if next.Phase == SplitJobPhaseAbandoning {
		if err := s.CheckLegacySplitAt(ctx, expected, ts); err != nil {
			return nil, err
		}
		keys = append(keys, CatalogV4PrepareKey(expected.JobID))
	}
	return keys, nil
}

// CheckLegacySplitAt rejects a pre-envelope job with a separate V4 decision.
// Even an unreadable decision is not proof that legacy dispatch is safe.
func (s *CatalogStore) CheckLegacySplitAt(ctx context.Context, expected SplitJob, ts uint64) error {
	if ts == 0 || expected.V4Attempt != [32]byte{} {
		return errors.WithStack(ErrCatalogSplitJobConflict)
	}
	job, found, err := s.liveSplitJobAt(ctx, expected.JobID, ts)
	if err != nil || !found || !SplitJobsEquivalent(job, expected) {
		return errors.Join(ErrCatalogSplitJobConflict, err)
	}
	_, err = s.store.GetAt(ctx, CatalogV4PrepareKey(job.JobID), ts)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil
	}
	return errors.Join(ErrCatalogSplitJobConflict, err)
}

func (s *CatalogStore) readFencedV4Job(ctx context.Context, job SplitJob, ts uint64) (V4PrepareCut, error) {
	version, err := s.versionAt(ctx, ts)
	if err != nil {
		return V4PrepareCut{}, err
	}
	if job.V4Attempt == [32]byte{} || version == 0 || job.FenceCatalogVersion != version || job.Phase != SplitJobPhaseDeltaCopy ||
		!job.PostFenceDrainCompleted || job.FenceTS == 0 || job.WorkingSourceRouteID == 0 {
		return V4PrepareCut{}, errors.WithStack(ErrCatalogSplitJobConflict)
	}
	return s.readV4PrepareRoute(ctx, job, ts)
}

func (s *CatalogStore) readV4PrepareRoute(ctx context.Context, job SplitJob, ts uint64) (V4PrepareCut, error) {
	raw, err := s.store.GetAt(ctx, CatalogRouteKey(job.WorkingSourceRouteID), ts)
	if err != nil {
		return V4PrepareCut{}, errors.WithStack(err)
	}
	r, err := DecodeRouteDescriptor(raw)
	if err != nil {
		return V4PrepareCut{}, err
	}
	c := V4PrepareCut{ReadTS: ts, Job: job, Route: r}
	if !c.fenced() {
		return V4PrepareCut{}, errors.WithStack(ErrCatalogSplitJobConflict)
	}
	raw, err = s.store.GetAt(ctx, CatalogV4PrepareKey(job.JobID), ts)
	if errors.Is(err, store.ErrKeyNotFound) {
		return c, nil
	}
	if err != nil {
		return V4PrepareCut{}, errors.WithStack(err)
	}
	return c.decodeDecision(raw)
}

func (c V4PrepareCut) decodeDecision(raw []byte) (V4PrepareCut, error) {
	d, err := DecodeCatalogV4Prepare(CatalogV4PrepareKey(c.Job.JobID), raw)
	if err != nil {
		return V4PrepareCut{}, err
	}
	if _, err := c.EncodeDecision(d); err != nil {
		return V4PrepareCut{}, errors.Join(ErrCatalogInvalidSplitJobRecord, err)
	}
	c.Decision = &d
	return c, nil
}

func (c V4PrepareCut) fenced() bool {
	j, r := c.Job, c.Route
	return r.State == RouteStateWriteFenced && !r.StagedVisibilityActive && r.RouteID == j.WorkingSourceRouteID &&
		r.ParentRouteID == j.SourceRouteID && r.GroupID == j.SourceGroupID && j.SourceGroupID != j.TargetGroupID &&
		len(j.SplitKey) > 0 && bytes.Equal(j.SplitKey, r.Start) && validV4End(r.End)
}

func validV4End(end []byte) bool { return end == nil || len(end) != 0 }

func (c V4PrepareCut) matches(d store.V4PrepareDecision) bool {
	j := c.Job
	return d.Attempt == j.V4Attempt && d.JobID == j.JobID && d.CatalogVersion == j.FenceCatalogVersion && d.Cut == j.FenceTS &&
		d.Source.Group == j.SourceGroupID && d.Target.Group == j.TargetGroupID && c.matchesChild(d)
}

func (c V4PrepareCut) matchesChild(d store.V4PrepareDecision) bool {
	r := c.Route
	return d.ParentRouteID == r.ParentRouteID && d.ChildRouteID == r.RouteID &&
		bytes.Equal(d.ChildStart, r.Start) && bytes.Equal(d.ChildEnd, r.End) && (d.ChildEnd == nil) == (r.End == nil)
}

func (c V4PrepareCut) EncodeDecision(d store.V4PrepareDecision) ([]byte, error) {
	if !c.fenced() || !c.matches(d) || !d.Valid() {
		return nil, errors.WithStack(ErrCatalogSplitJobConflict)
	}
	hash, err := OwnershipPartitionDescriptorHash(c.Route)
	if err != nil || !bytes.Equal(hash, d.ChildHash[:]) {
		return nil, errors.Join(ErrCatalogSplitJobConflict, err)
	}
	manifest, err := PlanMigrationV4Manifest(c.Route.Start, c.Route.End)
	if err != nil || manifest.Digest() != d.Manifest {
		return nil, errors.Join(ErrCatalogSplitJobConflict, err)
	}
	return encodeV4Prepare(d)
}

func DecodeCatalogV4Prepare(key, raw []byte) (store.V4PrepareDecision, error) {
	var d store.V4PrepareDecision
	if len(raw) < 2 || raw[0] != 1 || json.Unmarshal(raw[1:], &d) != nil || !d.Valid() {
		return store.V4PrepareDecision{}, errors.WithStack(ErrCatalogInvalidSplitJobRecord)
	}
	canonical, err := encodeV4Prepare(d)
	if err != nil || !bytes.Equal(raw, canonical) || !bytes.Equal(key, CatalogV4PrepareKey(d.JobID)) {
		return store.V4PrepareDecision{}, errors.Join(ErrCatalogInvalidSplitJobRecord, err)
	}
	return d, nil
}

func encodeV4Prepare(d store.V4PrepareDecision) ([]byte, error) {
	body, err := json.Marshal(d)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return append([]byte{1}, body...), nil
}
