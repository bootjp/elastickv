package kv

import (
	"context"
	"sync"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

var ErrSnapshotPrepareDrainPending = errors.Wrap(ErrTSOPhaseDActivationPending,
	"cross-group snapshot requires revalidated prepare evidence")

const (
	snapshotPrepareDrainInterval = time.Second
	snapshotPrepareDrainPages    = 16
)

type prepareDrainRecoveryGeneration interface {
	SnapshotReadGeneration() (uint64, bool)
}

type snapshotPrepareAuthority struct {
	configuration uint64
	term          uint64
	leader        string
	admission     [4]uint64
}

type snapshotPhaseDBoundary struct {
	tso        *TSOStateMachine
	generation uint64
	floor      uint64
	authority  snapshotPrepareAuthority
}

type snapshotPrepareBoundary struct {
	group      *ShardGroup
	generation uint64
	authority  snapshotPrepareAuthority
	phaseD     snapshotPhaseDBoundary
}

type snapshotPrepareProgress struct {
	boundary snapshotPrepareBoundary
	scan     prepareDrainScan
}

// WithProtectedSnapshotPrepareDrain makes protected snapshot issuance require
// an authoritative local revalidation of Phase D. Configure it before use.
func (s *ShardStore) WithProtectedSnapshotPrepareDrain(admission func(uint64) ([4]uint64, bool)) *ShardStore {
	s.snapshotPrepareDrain = &sync.Map{}
	s.snapshotPrepareAdmission = admission
	return s
}

func (s *ShardStore) snapshotPhaseD() (snapshotPhaseDBoundary, error) {
	tso := s.groups[0]
	if tso == nil || engineForGroup(tso) == nil || tso.TSOState == nil {
		return snapshotPhaseDBoundary{}, ErrSnapshotPrepareDrainPending
	}
	state := tso.TSOState
	generations, ok := state.backing.(prepareDrainRecoveryGeneration)
	if !ok {
		return snapshotPhaseDBoundary{}, ErrSnapshotPrepareDrainPending
	}
	generation, stable := generations.SnapshotReadGeneration()
	floor := state.PhaseDFloor()
	if !stable || !phaseDRecordsMatch(state, floor) {
		return snapshotPhaseDBoundary{}, ErrSnapshotPrepareDrainPending
	}
	authority, ready := s.snapshotPrepareAuthority(0, tso.Engine)
	if current, stable := generations.SnapshotReadGeneration(); !ready || !stable || generation != current {
		return snapshotPhaseDBoundary{}, ErrSnapshotPrepareDrainPending
	}
	return snapshotPhaseDBoundary{tso: state, generation: generation, floor: floor, authority: authority}, nil
}

func phaseDRecordsMatch(state *TSOStateMachine, floor uint64) bool {
	return state.CutoverActive() && state.PhaseDActive() && floor != 0 && state.PrepareEvidenceProtocolFloor() == floor
}

func (s *ShardStore) snapshotPrepareBoundary(ctx context.Context, id uint64, phaseD snapshotPhaseDBoundary) (snapshotPrepareBoundary, error) {
	group := s.groups[id]
	engine := engineForGroup(group)
	if engine == nil || group.Store == nil {
		return snapshotPrepareBoundary{}, ErrSnapshotPrepareDrainPending
	}
	generations, ok := group.Store.(prepareDrainRecoveryGeneration)
	if !ok {
		return snapshotPrepareBoundary{}, ErrSnapshotPrepareDrainPending
	}
	generation, stable := generations.SnapshotReadGeneration()
	authority, ready := s.snapshotPrepareAuthority(id, engine)
	if !stable || !ready {
		return snapshotPrepareBoundary{}, ErrSnapshotPrepareDrainPending
	}
	if err := snapshotPrepareControls(ctx, group, phaseD.floor); err != nil {
		return snapshotPrepareBoundary{}, err
	}
	if current, stable := generations.SnapshotReadGeneration(); !stable || current != generation {
		return snapshotPrepareBoundary{}, ErrSnapshotPrepareDrainPending
	}
	return snapshotPrepareBoundary{group, generation, authority, phaseD}, nil
}

func (s *ShardStore) snapshotPrepareAuthority(id uint64, engine raftengine.Engine) (snapshotPrepareAuthority, bool) {
	status := engine.Status()
	var admission [4]uint64
	if s.snapshotPrepareAdmission != nil {
		var ready bool
		if admission, ready = s.snapshotPrepareAdmission(id); !ready {
			return snapshotPrepareAuthority{}, false
		}
	}
	ready := !status.PendingConfChange && status.ConfigurationIndex != 0 && status.Term != 0 && status.Leader.ID != ""
	return snapshotPrepareAuthority{status.ConfigurationIndex, status.Term, status.Leader.ID, admission}, ready
}

func snapshotPrepareControls(ctx context.Context, group *ShardGroup, floor uint64) error {
	active, err := PrefixCommitTSFenceEnabled(ctx, group.Store)
	if err != nil {
		return err
	}
	enabled, err := PrepareEvidenceEnabled(ctx, group.Store)
	if err != nil {
		return err
	}
	fence, err := readPrepareEvidenceFenceFloor(ctx, group.Store)
	if err != nil {
		return err
	}
	sealed, release, err := readPrepareEvidenceCreationGate(ctx, group.Store)
	if err != nil {
		return err
	}
	if !active || !enabled || sealed || fence != floor || release != floor {
		return ErrSnapshotPrepareDrainPending
	}
	return nil
}

// RunProtectedSnapshotPrepareDrain revalidates each local replica. Followers
// use the existing authenticated leader read barrier and wait for local apply.
// The inspection cursor is private to the worker and to one recovery boundary.
func (s *ShardStore) RunProtectedSnapshotPrepareDrain(ctx context.Context) {
	if s.snapshotPrepareDrain == nil {
		return
	}
	progress := make(map[uint64]snapshotPrepareProgress)
	ticker := time.NewTicker(snapshotPrepareDrainInterval)
	defer ticker.Stop()
	for {
		s.revalidateSnapshotPrepares(ctx, progress)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *ShardStore) revalidateSnapshotPrepares(ctx context.Context, progress map[uint64]snapshotPrepareProgress) {
	phaseD, err := s.snapshotPhaseD()
	for id := range s.groups {
		if ctx.Err() != nil {
			return
		}
		if id == 0 {
			continue
		}
		if err == nil && s.revalidateSnapshotPrepareGroup(ctx, id, phaseD, progress) {
			continue
		}
		delete(progress, id)
		s.snapshotPrepareDrain.Delete(id)
	}
}

func (s *ShardStore) revalidateSnapshotPrepareGroup(ctx context.Context, id uint64, phaseD snapshotPhaseDBoundary, progress map[uint64]snapshotPrepareProgress) bool {
	scanCtx, cancel := context.WithTimeout(ctx, verifyLeaderTimeout)
	defer cancel()
	boundary, err := s.snapshotPrepareBoundary(scanCtx, id, phaseD)
	if err != nil {
		return false
	}
	if ready, ok := s.snapshotPrepareDrain.Load(id); ok && ready == boundary {
		return true
	}
	s.snapshotPrepareDrain.Delete(id)
	p, err := s.startSnapshotPrepareSlice(scanCtx, id, boundary, progress[id])
	if err != nil || !scanSnapshotPrepareSlice(scanCtx, boundary.group, &p.scan) {
		return false
	}
	return s.publishSnapshotPrepareSlice(ctx, id, p, progress)
}

func (s *ShardStore) startSnapshotPrepareSlice(ctx context.Context, id uint64, boundary snapshotPrepareBoundary, p snapshotPrepareProgress) (snapshotPrepareProgress, error) {
	if p.boundary == boundary {
		return p, nil
	}
	if err := s.fenceSnapshotPrepareInspection(ctx, id, boundary.group); err != nil {
		return snapshotPrepareProgress{}, err
	}
	return snapshotPrepareProgress{boundary: boundary, scan: prepareDrainScan{maxStartTS: ^uint64(0), history: true}}, nil
}

func (s *ShardStore) publishSnapshotPrepareSlice(ctx context.Context, id uint64, p snapshotPrepareProgress, progress map[uint64]snapshotPrepareProgress) bool {
	ctx, cancel := context.WithTimeout(ctx, verifyLeaderTimeout)
	defer cancel()
	phaseD, err := s.snapshotPhaseD()
	if err != nil || phaseD != p.boundary.phaseD {
		return false
	}
	current, err := s.snapshotPrepareBoundary(ctx, id, phaseD)
	if err != nil || current != p.boundary {
		return false
	}
	if p.scan.done {
		s.snapshotPrepareDrain.Store(id, current)
		delete(progress, id)
	} else {
		progress[id] = p
	}
	return true
}

func scanSnapshotPrepareSlice(ctx context.Context, group *ShardGroup, scan *prepareDrainScan) bool {
	for range snapshotPrepareDrainPages {
		unproven, err := scan.step(ctx, group.Store)
		if errors.Is(err, context.DeadlineExceeded) {
			return true // A later slice can resume the same generation.
		}
		if err != nil || unproven {
			return false
		}
		if scan.done {
			break
		}
	}
	return true
}

func (s *ShardStore) fenceSnapshotPrepareInspection(ctx context.Context, id uint64, group *ShardGroup) error {
	fence := func(owned context.Context) (struct{}, error) {
		engine := engineForGroup(group)
		index, err := snapshotPrepareReadIndex(owned, group, engine)
		if err != nil {
			return struct{}{}, err
		}
		if index == 0 {
			return struct{}{}, ErrSnapshotPrepareDrainPending
		}
		return struct{}{}, waitForLocalAppliedIndex(owned, group, index)
	}
	_, err := admittedOperation(ctx, s.operationAdmission, id, AdmissionData, fence)
	return err
}

func snapshotPrepareReadIndex(ctx context.Context, group *ShardGroup, engine raftengine.Engine) (uint64, error) {
	if engine.State() == raftengine.StateLeader {
		return linearizableReadEngineCtx(ctx, engine)
	}
	if group.leaderRead == nil {
		return 0, ErrSnapshotPrepareDrainPending
	}
	result, err := group.leaderRead(ctx)
	return result.appliedIndex, err
}

func (s *ShardStore) snapshotPrepareProof(ctx context.Context, groups map[uint64]struct{}) (map[uint64]snapshotPrepareBoundary, error) {
	if s.snapshotPrepareDrain == nil || len(groups) <= 1 {
		return nil, nil
	}
	phaseD, err := s.snapshotPhaseD()
	if err != nil {
		return nil, err
	}
	proof := make(map[uint64]snapshotPrepareBoundary, len(groups))
	for id := range groups {
		boundary, err := s.snapshotPrepareBoundary(ctx, id, phaseD)
		if err != nil {
			return nil, errors.Wrapf(err, "group %d prepare evidence", id)
		}
		if ready, ok := s.snapshotPrepareDrain.Load(id); !ok || ready != boundary {
			return nil, errors.Wrapf(ErrSnapshotPrepareDrainPending, "group %d", id)
		}
		proof[id] = boundary
	}
	return proof, s.validateSnapshotPrepareProof(proof)
}

func (s *ShardStore) validateSnapshotPrepareProof(proof map[uint64]snapshotPrepareBoundary) error {
	if len(proof) == 0 {
		return nil
	}
	phaseD, err := s.snapshotPhaseD()
	if err != nil {
		return err
	}
	for id, boundary := range proof {
		if boundary.phaseD != phaseD || !s.snapshotPrepareGenerationMatches(id, boundary) {
			return errors.Wrapf(ErrSnapshotPrepareDrainPending, "group %d changed since the snapshot fence", id)
		}
	}
	return nil
}

func (s *ShardStore) snapshotPrepareGenerationMatches(id uint64, boundary snapshotPrepareBoundary) bool {
	group := s.groups[id]
	if group == nil || group != boundary.group {
		return false
	}
	generations, ok := group.Store.(prepareDrainRecoveryGeneration)
	if !ok {
		return false
	}
	authority, ready := s.snapshotPrepareAuthority(id, engineForGroup(group))
	generation, stable := generations.SnapshotReadGeneration()
	return ready && stable && generation == boundary.generation && authority == boundary.authority
}
