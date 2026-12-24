package store

import (
	"context"
	"sync"

	"github.com/cockroachdb/errors"
)

// MigrationServingAdmissionReader is an optional compact, coherent serving
// view. It retains unknown legacy barriers, but excludes adopted legacy jobs
// and historical partition receipts not referenced by the active frontier.
// Full-history readers remain available for control CAS and receipt replay.
type MigrationServingAdmissionReader interface {
	MigrationServingAdmissionState(context.Context) (MigrationServingState, error)
}

// MigrationServingSummary is a catalog floor and conservative metadata-presence
// hint, never ownership authority. Present includes unarmed readiness and
// receipt-only history; an empty hint must not bypass route/configuration gates.
type MigrationServingSummary struct {
	CatalogVersionFloor uint64
	Present             bool
}

type MigrationServingSummaryReader interface {
	MigrationServingSummary(context.Context) (MigrationServingSummary, error)
}

// Protected by the store metadata mutex. Replaced, never mutated, after a
// successful metadata commit or validated restore. Readiness is kept in the
// existing cache under that same mutex rather than duplicated here.
type migrationServingAdmissionIndex struct {
	state   MigrationServingState
	summary MigrationServingSummary
}

func buildMigrationServingAdmission(ownership []MigrationOwnershipState, partitions MigrationOwnershipPartitionState) migrationServingAdmissionIndex {
	index := migrationServingAdmissionIndex{}
	index.summary.Present = len(ownership) != 0 || partitionHasEvidence(partitions)
	consumed := partitionAdoptedJobs(partitions)
	receipts := make(map[string]MigrationOwnershipPartitionReceipt, len(partitions.Receipts))
	for _, r := range partitions.Receipts {
		receipts[string(r.ReceiptID)] = r
	}
	index.state.Ownership, index.summary.CatalogVersionFloor = admissionLegacyOwnership(ownership, consumed)
	index.state.Partitions.Generation = partitions.Generation
	index.state.Partitions.Partitions = partitions.Partitions
	used := make(map[string]bool)
	for _, p := range partitions.Partitions {
		index.summary.CatalogVersionFloor = max(index.summary.CatalogVersionFloor, p.CatalogVersion)
		id := string(p.ReceiptID)
		if !used[id] {
			index.state.Partitions.Receipts = append(index.state.Partitions.Receipts, receipts[id])
			used[id] = true
		}
	}
	index.state.Ownership = cloneMigrationOwnership(index.state.Ownership)
	index.state.Partitions = clonePartitionState(index.state.Partitions)
	index.state.Partitions.servingEvidence = buildPartitionEvidenceIndex(index.state.Partitions)
	return index
}

func partitionAdoptedJobs(state MigrationOwnershipPartitionState) map[uint64]bool {
	consumed := make(map[uint64]bool)
	for _, receipt := range state.Receipts {
		for _, ref := range receipt.Transition.Before {
			if ref.LegacyJobID != 0 {
				consumed[ref.LegacyJobID] = true
			}
		}
		// Guarded Acquire/Clear creates a new job certificate and frontier in
		// the same commit; its Before references name the superseded partition,
		// not the newly created job. That new ledger is history, not a second
		// certificate competing with the frontier at the same catalog version.
		if receipt.Transition.Operation == MigrationOwnershipPartitionJobOperation {
			for _, after := range receipt.Transition.After {
				consumed[after.MigrationJobID] = true
			}
		}
	}
	return consumed
}

func admissionLegacyOwnership(ownership []MigrationOwnershipState, consumed map[uint64]bool) ([]MigrationOwnershipState, uint64) {
	var retained []MigrationOwnershipState
	var floor uint64
	for _, old := range ownership {
		if !MigrationOwnershipEvidenceValid(old) {
			retained = append(retained, old)
			continue
		}
		floor = max(floor, old.CatalogVersion)
		if !consumed[old.JobID] {
			retained = append(retained, old)
		}
	}
	return retained, floor
}

func (i migrationServingAdmissionIndex) view(readiness []TargetStagedReadinessState) MigrationServingState {
	return MigrationServingState{Ownership: cloneMigrationOwnership(i.state.Ownership),
		Partitions: clonePartitionState(i.state.Partitions), Readiness: cloneReadinessStates(readiness)}
}

func (i migrationServingAdmissionIndex) withReadiness(readiness []TargetStagedReadinessState) MigrationServingSummary {
	summary := i.summary
	summary.Present = summary.Present || len(readiness) != 0
	return summary
}

func (s *mvccStore) MigrationServingAdmissionState(ctx context.Context) (MigrationServingState, error) {
	if err := ctx.Err(); err != nil {
		return MigrationServingState{}, errors.WithStack(err)
	}
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.MigrationServingAdmissionState(ctx)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if len(s.readinessOverlay) != 0 {
		return s.migrationAdmission.view(mergedEntryReadiness(s.migrationReadinessCache, s.readinessOverlay)), nil
	}
	return s.migrationAdmission.view(s.migrationReadinessCache), nil
}

func (s *pebbleStore) MigrationServingAdmissionState(ctx context.Context) (MigrationServingState, error) {
	if err := ctx.Err(); err != nil {
		return MigrationServingState{}, errors.WithStack(err)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	index, readiness := s.entryMigrationServingAdmission(ctx)
	return index.view(readiness), nil
}

func (s *mvccStore) MigrationServingSummary(ctx context.Context) (MigrationServingSummary, error) {
	if err := ctx.Err(); err != nil {
		return MigrationServingSummary{}, errors.WithStack(err)
	}
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.MigrationServingSummary(ctx)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	view := s.migrationAdmission.withReadiness(s.migrationReadinessCache)
	view.Present = view.Present || len(s.readinessOverlay) != 0
	return view, nil
}

func (s *pebbleStore) MigrationServingSummary(ctx context.Context) (MigrationServingSummary, error) {
	if err := ctx.Err(); err != nil {
		return MigrationServingSummary{}, errors.WithStack(err)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	index, readiness := s.entryMigrationServingAdmission(ctx)
	return index.withReadiness(readiness), nil
}

func (s *pebbleStore) entryMigrationServingAdmission(ctx context.Context) (migrationServingAdmissionIndex, []TargetStagedReadinessState) {
	state, readiness := s.migrationAdmission, s.migrationReadinessCache
	sc := s.raftEntryScopeFrom(ctx)
	if sc == nil {
		return state, readiness
	}
	if clear := sc.v4ParticipantOwnership; clear != nil {
		return buildMigrationServingAdmission(clear.ownership, clear.partitions),
			upsertReadinessCacheWithoutJob(cloneReadinessStates(readiness), clear.job)
	}
	if len(sc.readiness) != 0 {
		return state, mergedEntryReadiness(readiness, sc.readiness)
	}
	return state, readiness
}

var _ MigrationServingAdmissionReader = (*mvccStore)(nil)
var _ MigrationServingAdmissionReader = (*pebbleStore)(nil)
var _ MigrationServingSummaryReader = (*mvccStore)(nil)
var _ MigrationServingSummaryReader = (*pebbleStore)(nil)

// MigrationServingProbe validates published migration evidence before taking
// the apply lock. It runs the bounded local read only if that evidence is
// still current and serializes the read with apply. Neither callback may
// mutate the store or wait for a Raft operation.
type MigrationServingProbe interface {
	ProbeMigrationServing(admit func(MigrationServingState) bool, read func() bool) bool
}

func (s *mvccStore) ProbeMigrationServing(admit func(MigrationServingState) bool, read func() bool) bool {
	return probePublishedMigrationServing(&s.applyMu, &s.mtx, &s.migrationAdmission, &s.migrationReadinessCache, admit, read)
}

func (s *pebbleStore) ProbeMigrationServing(admit func(MigrationServingState) bool, read func() bool) bool {
	return probePublishedMigrationServing(&s.applyMu, &s.mtx, &s.migrationAdmission, &s.migrationReadinessCache, admit, read)
}

// The admission index and published readiness slices are replaced rather
// than mutated. Holding their backing slices pins their identities across
// the optimistic check, without copying or walking history under applyMu.
func probePublishedMigrationServing(applyMu *sync.Mutex, metadataMu *sync.RWMutex,
	index *migrationServingAdmissionIndex, readiness *[]TargetStagedReadinessState,
	admit func(MigrationServingState) bool, read func() bool,
) bool {
	metadataMu.RLock()
	captured, guards := *index, *readiness
	metadataMu.RUnlock()
	if !admit(captured.view(guards)) {
		return false
	}

	applyMu.Lock()
	defer applyMu.Unlock()
	metadataMu.RLock()
	current := sameMigrationServingIndex(captured, *index) && samePublishedSlice(guards, *readiness)
	metadataMu.RUnlock()
	return current && read()
}

func sameMigrationServingIndex(a, b migrationServingAdmissionIndex) bool {
	left, right := a.state.Partitions, b.state.Partitions
	return a.summary == b.summary && left.Generation == right.Generation &&
		samePublishedSlice(a.state.Ownership, b.state.Ownership) &&
		samePublishedSlice(left.Partitions, right.Partitions) &&
		samePublishedSlice(left.Receipts, right.Receipts)
}

func samePublishedSlice[T any](a, b []T) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
}
