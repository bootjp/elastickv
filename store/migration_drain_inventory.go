package store

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const migrationDrainInventoryKey = "migration-drain/inventory"
const migrationDrainInventoryVersion = 1

// ErrMigrationDrainEvidenceUnavailable means the group lacks an exhaustive,
// replicated inventory of affected jobs and their terminal outcomes at this cut.
var ErrMigrationDrainEvidenceUnavailable = errors.New("route-scoped migration job drain evidence unavailable")

type MigrationDrainOutcome uint8

const (
	MigrationDrainPending MigrationDrainOutcome = iota + 1
	MigrationDrainCompleted
	MigrationDrainAbandoned
)

type MigrationDrainBracketOutcome uint8

const (
	MigrationDrainBracketPending MigrationDrainBracketOutcome = iota + 1
	MigrationDrainBracketImported
	MigrationDrainBracketEmpty
	MigrationDrainBracketDiscarded
)

type MigrationDrainBracket struct {
	BracketID uint64
	Outcome   MigrationDrainBracketOutcome
}

// MigrationDrainJob records independent catalog, source and target outcomes.
// Source closure includes capture, fences and cleanup. Target closure includes
// import, promotion and cleanup. Brackets from the authoritative plan are sorted by ID,
// including brackets that produced no rows. An empty bracket requires a receipt.
type MigrationDrainJob struct {
	JobID                   uint64
	Catalog, Source, Target MigrationDrainOutcome
	ExpectedBrackets        uint32
	Brackets                []MigrationDrainBracket
}

// MigrationDrainInventory is the complete set of jobs affecting Group at the
// publication entry Index. Jobs must be sorted by ID. A non-nil empty list is
// an explicit attestation of no jobs. FenceDigest identifies the authenticated
// catalog fence and participant evidence used by the replicated command.
type MigrationDrainInventory struct {
	Group, Index, CatalogIndex uint64
	Lineage                    [16]byte
	FenceDigest                [sha256.Size]byte
	Jobs                       []MigrationDrainJob
}

type MigrationDrainInventoryStore interface {
	StageMigrationDrainInventory(context.Context, MigrationDrainInventory) error
	ReadMigrationDrainInventory(context.Context) (MigrationDrainInventory, error)
	VerifiedMigrationDrainAttempt(context.Context, uint64, [32]byte) ([32]byte, error)
}

var _ MigrationDrainInventoryStore = (*pebbleStore)(nil)

// StageMigrationDrainInventory is for a dedicated, authenticated Raft command.
// Before proposing it, the coordinator must fence reservations and migration
// writes for the group, reconcile legacy history and verify all catalog and
// participant evidence. The FSM must verify that evidence against the command,
// its group and its cut. The fence must stay in force through activation,
// including against delayed commands and legacy writers. This store method
// validates the representation and scope; it does not authenticate completeness.
func (s *pebbleStore) StageMigrationDrainInventory(ctx context.Context, inventory MigrationDrainInventory) error {
	scope := s.raftEntryScopeFrom(ctx)
	if !validMigrationDrainScope(scope, inventory.Index) {
		return errors.WithStack(ErrRaftControlScopeRequired)
	}
	if scope.dataAttempted || scope.touched || scope.batch.Count() != 0 {
		return scope.fail(errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "inventory requires a dedicated Raft entry"))
	}
	encoded, err := encodeMigrationDrainInventory(inventory)
	if err != nil {
		return scope.fail(err)
	}
	if err := s.validateDrainPublication(ctx, inventory); err != nil {
		return scope.fail(err)
	}
	if err := s.StageRaftControlMetadata(context.WithValue(ctx, migrationDrainStageKey{}, true), []byte(migrationDrainInventoryKey), encoded); err != nil {
		return err
	}
	scope.drainPublication = true
	return nil
}

type migrationDrainStageKey struct{}

func validMigrationDrainScope(scope *raftEntryScope, index uint64) bool {
	return scope != nil && !scope.closed && !scope.controlOnly && index != 0 && index == scope.appliedIndex
}

func (s *pebbleStore) validateDrainPublication(ctx context.Context, inventory MigrationDrainInventory) error {
	if _, err := s.ReadRaftControlMetadata(ctx, []byte(routeActivationKey)); !errors.Is(err, ErrKeyNotFound) {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	applied, known, err := s.LastAppliedIndex()
	if err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	if !known || inventory.Index <= applied {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "inventory must advance the durable Raft cut")
	}
	if err := s.checkMigrationDrainIdentity(ctx, inventory, applied); err != nil {
		return err
	}
	return s.checkPreviousDrainInventory(ctx, inventory, applied)
}

func (s *pebbleStore) ReadMigrationDrainInventory(ctx context.Context) (MigrationDrainInventory, error) {
	encoded, err := s.ReadRaftControlMetadata(ctx, []byte(migrationDrainInventoryKey))
	if errors.Is(err, ErrKeyNotFound) {
		return MigrationDrainInventory{}, err
	}
	if err != nil {
		return MigrationDrainInventory{}, errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	return decodeMigrationDrainInventory(encoded)
}

func (s *pebbleStore) checkMigrationDrainIdentity(ctx context.Context, inventory MigrationDrainInventory, applied uint64) error {
	logical, found, err := s.ReadMVCCActivation(ctx)
	if err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	if !found || logical.Index > applied || inventory.Group != logical.Group || inventory.Lineage != logical.Lineage {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "inventory does not match the local activation lineage")
	}
	return nil
}

// Reattestation can prune terminal jobs. Unresolved jobs keep their identity
// and planned brackets until the new attestation explicitly closes them.
func (s *pebbleStore) checkPreviousDrainInventory(ctx context.Context, next MigrationDrainInventory, applied uint64) error {
	previous, err := s.ReadMigrationDrainInventory(ctx)
	if errors.Is(err, ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if previous.Index > applied || previous.CatalogIndex > next.CatalogIndex || previous.Group != next.Group || previous.Lineage != next.Lineage {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "inventory provenance regressed or changed")
	}
	for _, job := range previous.Jobs {
		if !job.terminal() && !next.coversDrainPlan(job) {
			return errors.Wrapf(ErrMigrationDrainEvidenceUnavailable, "inventory dropped the plan for open job %d", job.JobID)
		}
	}
	return nil
}

func (inventory MigrationDrainInventory) coversDrainPlan(job MigrationDrainJob) bool {
	i, found := slices.BinarySearchFunc(inventory.Jobs, job.JobID, compareDrainJobID)
	return found && slices.EqualFunc(job.Brackets, inventory.Jobs[i].Brackets, func(a, b MigrationDrainBracket) bool {
		return a.BracketID == b.BracketID
	})
}

// ActivationAttempt binds member approvals to one exact inventory publication.
// Reattesting the same fence at another index requires new signatures.
func (inventory MigrationDrainInventory) ActivationAttempt() ([32]byte, error) {
	record, err := encodeMigrationDrainInventory(inventory)
	if err != nil {
		return [32]byte{}, err
	}
	h := sha256.New()
	h.Write([]byte("elastickv/migration/v4/drain-attempt\x00"))
	h.Write(record)
	return [32]byte(h.Sum(nil)), nil
}

func (s *pebbleStore) VerifiedMigrationDrainAttempt(ctx context.Context, index uint64, fence [32]byte) ([32]byte, error) {
	scope := s.raftEntryScopeFrom(ctx)
	if !validMigrationDrainScope(scope, index) {
		return [32]byte{}, errors.WithStack(ErrRaftControlScopeRequired)
	}
	if scope.dataAttempted || scope.touched || scope.batch.Count() != 0 {
		return [32]byte{}, errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "drain check requires the pre-entry Raft cut")
	}
	return s.verifyDrainInventory(ctx, scope, fence)
}

func (s *pebbleStore) verifyDrainInventory(ctx context.Context, scope *raftEntryScope, fence [32]byte) ([32]byte, error) {
	inventory, err := s.ReadMigrationDrainInventory(ctx)
	if errors.Is(err, ErrKeyNotFound) {
		return [32]byte{}, s.checkMigrationDrainPromotions(scope, nil)
	}
	if err != nil {
		return [32]byte{}, err
	}
	if err := s.checkMigrationDrainCut(ctx, inventory, scope.appliedIndex); err != nil {
		return [32]byte{}, err
	}
	// A terminal inventory from a different catalog fence cannot satisfy
	// the activation approved by the voters and applying learners.
	if fence == [32]byte{} || inventory.FenceDigest != fence {
		return [32]byte{}, errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "activation drain fence mismatch")
	}
	if err := inventory.VerifyTerminal(); err != nil {
		return [32]byte{}, err
	}
	if err := s.checkMigrationDrainPromotions(scope, &inventory); err != nil {
		return [32]byte{}, err
	}
	if err := s.checkLocalMigrationDrainEvidence(ctx, scope, inventory.Jobs); err != nil {
		return [32]byte{}, err
	}
	return inventory.ActivationAttempt()
}

func (s *pebbleStore) checkMigrationDrainCut(ctx context.Context, inventory MigrationDrainInventory, index uint64) error {
	applied, known, err := s.LastAppliedIndex()
	if err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	if !known || inventory.Index != applied || applied >= index {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "inventory does not match the durable Raft cut")
	}
	return s.checkMigrationDrainIdentity(ctx, inventory, applied)
}

// VerifyTerminal requires outcomes for every participating legacy job.
func (inventory MigrationDrainInventory) VerifyTerminal() error {
	for _, job := range inventory.Jobs {
		if !job.terminal() {
			return errors.Wrapf(ErrMVCCHistoryNotDrained, "migration job %d is still open", job.JobID)
		}
	}
	return nil
}

// Promotion state can veto an inventory and preserve the legacy undrained
// verdict. A finished cursor alone cannot establish drain or completeness.
func (s *pebbleStore) checkMigrationDrainPromotions(scope *raftEntryScope, inventory *MigrationDrainInventory) error {
	raw, closer, err := scope.batch.Get(s.keys.meta(migrationPromoteMetaKeyBytes))
	if errors.Is(err, pebble.ErrNotFound) {
		return migrationDrainPromotionVerdict(nil, inventory)
	}
	if err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	states, valid := decodeMigrationPromotionStates(raw)
	if err := closer.Close(); err != nil {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	if !valid {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "corrupt migration promotion state metadata")
	}
	return migrationDrainPromotionVerdict(states, inventory)
}

func migrationDrainPromotionVerdict(states map[uint64]PromotionState, inventory *MigrationDrainInventory) error {
	for _, state := range states {
		if !state.Done {
			return errors.WithStack(ErrMVCCHistoryNotDrained)
		}
	}
	if inventory == nil {
		return errors.WithStack(ErrMigrationDrainEvidenceUnavailable)
	}
	for id := range states {
		if _, found := slices.BinarySearchFunc(inventory.Jobs, id, compareDrainJobID); !found {
			return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "inventory omits a job with promotion state")
		}
	}
	return nil
}

func compareDrainJobID(job MigrationDrainJob, id uint64) int {
	return cmp.Compare(job.JobID, id)
}

func (job MigrationDrainJob) terminal() bool {
	if job.Catalog == MigrationDrainPending || job.Catalog != job.Source || job.Catalog != job.Target {
		return false
	}
	for _, bracket := range job.Brackets {
		if bracket.Outcome == MigrationDrainBracketEmpty {
			continue
		}
		if job.Catalog == MigrationDrainCompleted && bracket.Outcome != MigrationDrainBracketImported ||
			job.Catalog == MigrationDrainAbandoned && bracket.Outcome != MigrationDrainBracketDiscarded {
			return false
		}
	}
	return true
}

func (inventory MigrationDrainInventory) valid() bool {
	if inventory.Index == 0 || inventory.CatalogIndex == 0 || inventory.Lineage == [16]byte{} ||
		inventory.FenceDigest == [sha256.Size]byte{} || inventory.Jobs == nil {
		return false
	}
	var previous uint64
	for _, job := range inventory.Jobs {
		if job.JobID <= previous || !job.valid() {
			return false
		}
		previous = job.JobID
	}
	return true
}

func (job MigrationDrainJob) valid() bool {
	return job.Catalog.valid() && job.Source.valid() && job.Target.valid() && job.validBracketPlan()
}

func (job MigrationDrainJob) validBracketPlan() bool {
	if job.ExpectedBrackets == 0 || uint64(len(job.Brackets)) != uint64(job.ExpectedBrackets) {
		return false
	}
	for i, bracket := range job.Brackets {
		if bracket.Outcome < MigrationDrainBracketPending || bracket.Outcome > MigrationDrainBracketDiscarded {
			return false
		}
		if i > 0 && job.Brackets[i-1].BracketID >= bracket.BracketID {
			return false
		}
	}
	return true
}

func (outcome MigrationDrainOutcome) valid() bool {
	return outcome >= MigrationDrainPending && outcome <= MigrationDrainAbandoned
}

func encodeMigrationDrainInventory(inventory MigrationDrainInventory) ([]byte, error) {
	if !inventory.valid() {
		return nil, errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "invalid migration drain inventory")
	}
	body, err := json.Marshal(inventory)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	record := append([]byte{migrationDrainInventoryVersion}, body...)
	digest := sha256.Sum256(record)
	return append(record, digest[:]...), nil
}

func decodeMigrationDrainInventory(raw []byte) (MigrationDrainInventory, error) {
	var inventory MigrationDrainInventory
	if len(raw) <= 1+sha256.Size || raw[0] != migrationDrainInventoryVersion || len(raw) > maxSnapshotValueSize {
		return inventory, errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "invalid migration drain inventory format")
	}
	record, checksum := raw[:len(raw)-sha256.Size], raw[len(raw)-sha256.Size:]
	digest := sha256.Sum256(record)
	if !bytes.Equal(checksum, digest[:]) {
		return inventory, errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "corrupt migration drain inventory")
	}
	if err := json.Unmarshal(record[1:], &inventory); err != nil {
		return inventory, errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	canonical, err := encodeMigrationDrainInventory(inventory)
	if err != nil || !bytes.Equal(raw, canonical) {
		return inventory, errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "invalid or noncanonical migration drain inventory")
	}
	return inventory, nil
}
