package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"math"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// A V4 catalog command carries intent. Apply derives the mutation batch from
// the applied catalog. The guarded catalog transaction format remains closed
// after fixed CAS activation.
const migrationV4CatalogFrame = "\xf4V4C"

type MigrationV4CatalogCommand struct {
	ExpectedVersion uint64
	CatalogRouteID  uint64
	CommitTS        uint64
	ParentRouteID   uint64
	ParentDigest    [sha256.Size]byte
	TargetGroupID   uint64
	SplitKey        []byte
	AbortJobID      uint64
	Commit          *V4CatalogCommit `json:",omitempty"`
}

// V4CatalogCommit carries the independent source and target terminal views.
// The catalog derives the route mutation and version from applied state.
type V4CatalogCommit struct {
	Source, Target distribution.MigrationDecision
}

func MarshalMigrationV4CatalogCommand(command MigrationV4CatalogCommand) ([]byte, error) {
	if !command.valid() {
		return nil, errors.WithStack(ErrInvalidGuardedBootstrapInner)
	}
	raw, err := json.Marshal(command)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(raw) > raftbootstrap.MaxFileSize-len(migrationV4CatalogFrame) {
		return nil, errors.WithStack(ErrInvalidGuardedBootstrapInner)
	}
	return append([]byte(migrationV4CatalogFrame), raw...), nil
}

func (c MigrationV4CatalogCommand) valid() bool {
	if !c.validCatalogCut() {
		return false
	}
	if c.Commit != nil {
		job := c.Commit.Source.Cut.JobID
		return c.AbortJobID == 0 && c.hasNoReservationFields() && job != 0 && job == c.Commit.Target.Cut.JobID
	}
	if c.AbortJobID != 0 {
		return c.hasNoReservationFields()
	}
	return c.validReservation()
}

func (c MigrationV4CatalogCommand) validCatalogCut() bool {
	return c.CatalogRouteID != 0 && c.ExpectedVersion != 0 && c.ExpectedVersion < math.MaxUint64-1 &&
		c.CommitTS != 0 && c.CommitTS != math.MaxUint64
}

func (c MigrationV4CatalogCommand) reservesJob() bool {
	return c.AbortJobID == 0 && c.Commit == nil
}

func (c MigrationV4CatalogCommand) hasNoReservationFields() bool {
	return c.ParentRouteID == 0 && c.ParentDigest == ([sha256.Size]byte{}) && c.TargetGroupID == 0 && c.SplitKey == nil
}

func (c MigrationV4CatalogCommand) validReservation() bool {
	return c.ExpectedVersion < math.MaxUint64-2 && c.CommitTS < math.MaxUint64-1 &&
		c.ParentRouteID != 0 && c.ParentDigest != ([sha256.Size]byte{}) && c.TargetGroupID != 0 && len(c.SplitKey) != 0
}

func IsMigrationV4CatalogCommand(inner []byte) bool {
	return bytes.HasPrefix(inner, []byte(migrationV4CatalogFrame))
}

func decodeMigrationV4CatalogCommand(inner []byte) (MigrationV4CatalogCommand, error) {
	var command MigrationV4CatalogCommand
	if err := json.Unmarshal(inner[len(migrationV4CatalogFrame):], &command); err != nil {
		return command, errors.Join(ErrInvalidGuardedBootstrapInner, err)
	}
	canonical, err := MarshalMigrationV4CatalogCommand(command)
	if err != nil || !bytes.Equal(inner, canonical) {
		return command, errors.Join(ErrInvalidGuardedBootstrapInner, err)
	}
	return command, nil
}

func (f *kvFSM) stageMigrationV4Catalog(ctx context.Context, policy raftbootstrap.PolicyRecord, inner []byte, receipt *raftbootstrap.GuardedReceipt) error {
	if policy.Version != raftbootstrap.PolicyRouteVersion || !f.commitTSFenceEnabled.Load() {
		receipt.Verdict = raftbootstrap.GuardedReceiptRejectedFixedCatalog
		return nil
	}
	if native := f.pendingNativeConfiguration; native == nil || !v4NativeCatalogConfigurationMatches(*native, policy.Configuration) {
		receipt.Verdict = raftbootstrap.GuardedReceiptRejectedStaleWitness
		return nil
	}
	return f.applyMigrationV4CatalogIntent(ctx, policy, inner, receipt)
}

func v4NativeCatalogConfigurationMatches(native raftengine.NativeConfiguration, expected raftbootstrap.Configuration) bool {
	return stableMigrationConfiguration(native) && VerifyAppliedBootstrapConfiguration(native, expected) == nil
}

func v4CatalogOperationKey(id raftbootstrap.OperationID) []byte {
	return append([]byte(store.RaftControlReceiptKeyPrefix+"v4-catalog-operation/"), id[:]...)
}

// VerifyV4CatalogOperation reads the immutable effect receipt after the
// caller has obtained an applied catalog barrier.
func VerifyV4CatalogOperation(ctx context.Context, st store.RaftControlMetadataStore,
	id raftbootstrap.OperationID, inner []byte,
) (bool, error) {
	raw, err := st.ReadRaftControlMetadata(ctx, v4CatalogOperationKey(id))
	if errors.Is(err, store.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	digest := sha256.Sum256(inner)
	if !bytes.Equal(raw, digest[:]) {
		return false, errors.WithStack(ErrGuardedBootstrapReceiptConflict)
	}
	return true, nil
}

func (f *kvFSM) applyMigrationV4CatalogIntent(ctx context.Context, policy raftbootstrap.PolicyRecord, inner []byte, receipt *raftbootstrap.GuardedReceipt) error {
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	key := v4CatalogOperationKey(receipt.OperationID)
	digest := sha256.Sum256(inner)
	prior, err := metadata.ReadRaftControlMetadata(ctx, key)
	switch {
	case err == nil:
		if !bytes.Equal(prior, digest[:]) {
			receipt.Verdict = raftbootstrap.GuardedReceiptRejectedCatalogState
		}
		return nil
	case !errors.Is(err, store.ErrKeyNotFound):
		return errors.WithStack(err)
	}
	err = f.stageMigrationV4CatalogWrites(ctx, policy, inner, receipt.Entry.Index)
	if errors.IsAny(err, errMigrationV4CatalogState, ErrTxnLocked, distribution.ErrMigrationReservationTooLarge) {
		receipt.Verdict = raftbootstrap.GuardedReceiptRejectedCatalogState
		return nil
	}
	if err != nil {
		return err
	}
	return errors.WithStack(metadata.StageRaftControlMetadata(ctx, key, digest[:]))
}

func (f *kvFSM) stageMigrationV4CatalogWrites(ctx context.Context, policy raftbootstrap.PolicyRecord, inner []byte, index uint64) error {
	command, err := decodeMigrationV4CatalogCommand(inner)
	if err != nil {
		return err
	}
	at := f.store.LastCommitTS()
	if at == 0 || at >= command.CommitTS || f.backupTimestampFloor.Load() >= command.CommitTS {
		return errMigrationV4CatalogState
	}
	catalog := distribution.NewCatalogStore(f.store, distribution.WithCatalogRouteDescriptorV2Writes(true))
	if err := f.verifyMigrationV4CatalogAuthority(ctx, command, at, policy.Identity.Group); err != nil {
		return err
	}
	if err := checkV4CatalogMutationBudget(ctx, catalog, command, at); err != nil {
		return err
	}
	mutations, err := f.buildV4CatalogMutations(ctx, catalog, command, at)
	if err != nil || len(mutations) == 0 {
		return err
	}
	return f.stageV4CatalogMutations(ctx, command, index, at, mutations)
}

func checkV4CatalogMutationBudget(ctx context.Context, catalog *distribution.CatalogStore, command MigrationV4CatalogCommand, at uint64) error {
	err := catalog.CheckProtectedMigrationApplyBudget(ctx, at, command.ExpectedVersion, command.reservesJob())
	if errors.Is(err, distribution.ErrMigrationApplyBudget) {
		return errMigrationV4CatalogState
	}
	return errors.WithStack(err)
}

func (f *kvFSM) buildV4CatalogMutations(ctx context.Context, catalog *distribution.CatalogStore, command MigrationV4CatalogCommand, at uint64) ([]*store.KVPairMutation, error) {
	if command.Commit != nil {
		mutations, err := catalog.BuildMigrationCommitAt(ctx, at, command.Commit.Source, command.Commit.Target)
		if v4CatalogCommitRejected(err) {
			return nil, errMigrationV4CatalogState
		}
		return mutations, errors.WithStack(err)
	}
	if command.AbortJobID != 0 {
		return command.buildAbort(ctx, catalog, at)
	}
	return f.buildV4CatalogSplit(ctx, catalog, command, at)
}

func v4CatalogCommitRejected(err error) bool {
	// BuildMigrationCommitAt joins some storage failures with the decision
	// sentinel. Only a single cause can represent a semantic rejection.
	cause := errors.Cause(err)
	_, joined := cause.(interface{ Unwrap() []error })
	return !joined && errors.IsAny(cause, distribution.ErrMigrationDecision, distribution.ErrMigrationAborted, store.ErrKeyNotFound)
}

func (f *kvFSM) stageV4CatalogMutations(ctx context.Context, command MigrationV4CatalogCommand, index, at uint64, mutations []*store.KVPairMutation) error {
	observerMutations := migrationV4CatalogObserverMutations(mutations)
	if err := f.assertNoConflictingTxnLocks(ctx, observerMutations, nil, 0); err != nil {
		return err
	}
	if err := f.store.ApplyMutationsRaftAtFenced(ctx, mutations, [][]byte{distribution.CatalogVersionKey()}, at, command.CommitTS, index); err != nil {
		return errors.WithStack(err)
	}
	f.notifyApplyObservers(command.CommitTS, observerMutations)
	return nil
}

var errMigrationV4CatalogState = errors.New("V4 catalog state does not match the operation")

func (f *kvFSM) verifyMigrationV4CatalogAuthority(ctx context.Context, cmd MigrationV4CatalogCommand, at, group uint64) error {
	key := distribution.CatalogVersionKey()
	raw, err := f.store.GetAt(ctx, key, at)
	if err != nil {
		return errors.WithStack(err)
	}
	version, err := distribution.DecodeCatalogVersion(raw)
	if err != nil {
		return errors.WithStack(err)
	}
	if version != cmd.ExpectedVersion {
		return errMigrationV4CatalogState
	}
	route, err := f.readMigrationV4CatalogRoute(ctx, at, cmd.CatalogRouteID)
	if err != nil {
		return err
	}
	if route.GroupID != group || route.State != distribution.RouteStateActive ||
		bytes.Compare(route.Start, key) > 0 || (len(route.End) != 0 && bytes.Compare(key, route.End) >= 0) {
		return errMigrationV4CatalogState
	}
	return nil
}

func (f *kvFSM) readMigrationV4CatalogRoute(ctx context.Context, at, id uint64) (distribution.RouteDescriptor, error) {
	raw, err := f.store.GetAt(ctx, distribution.CatalogRouteKey(id), at)
	if errors.Is(err, store.ErrKeyNotFound) {
		return distribution.RouteDescriptor{}, errMigrationV4CatalogState
	}
	if err != nil {
		return distribution.RouteDescriptor{}, errors.WithStack(err)
	}
	route, err := distribution.DecodeRouteDescriptor(raw)
	if err != nil {
		return distribution.RouteDescriptor{}, errors.WithStack(err)
	}
	if route.RouteID != id {
		return distribution.RouteDescriptor{}, errMigrationV4CatalogState
	}
	return route, nil
}

func (f *kvFSM) buildV4CatalogSplit(ctx context.Context, catalog *distribution.CatalogStore, c MigrationV4CatalogCommand, at uint64) ([]*store.KVPairMutation, error) {
	parent, err := f.readMigrationV4CatalogRoute(ctx, at, c.ParentRouteID)
	if err != nil {
		return nil, err
	}
	digest, err := distribution.OwnershipPartitionDescriptorHash(parent)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !bytes.Equal(digest, c.ParentDigest[:]) || !validMigrationV4CatalogSplit(parent, c) {
		return nil, errMigrationV4CatalogState
	}
	if _, err := distribution.PlanMigrationV4Manifest(c.SplitKey, parent.End); err != nil {
		return nil, errMigrationV4CatalogState
	}
	_, mutations, err := catalog.BuildMigrationSplitFenceAt(ctx, at, c.CommitTS, c.ExpectedVersion, c.TargetGroupID, parent, c.SplitKey)
	return mutations, errors.WithStack(err)
}

func validMigrationV4CatalogSplit(parent distribution.RouteDescriptor, c MigrationV4CatalogCommand) bool {
	// The catalog group must keep serving the catalog through PREPARE and ABORT.
	if parent.RouteID == c.CatalogRouteID && bytes.Compare(c.SplitKey, distribution.CatalogVersionKey()) <= 0 {
		return false
	}
	return parent.State == distribution.RouteStateActive && !parent.StagedVisibilityActive &&
		parent.MigrationJobID == 0 && parent.MinWriteTSExclusive == 0 && parent.GroupID != c.TargetGroupID &&
		bytes.Compare(c.SplitKey, parent.Start) > 0 && (len(parent.End) == 0 || bytes.Compare(c.SplitKey, parent.End) < 0)
}

func (c MigrationV4CatalogCommand) buildAbort(ctx context.Context, catalog *distribution.CatalogStore, at uint64) ([]*store.KVPairMutation, error) {
	// Once committed, the job cannot be aborted even if another operation
	// changed or fenced its target route afterward.
	_, committed, err := catalog.MigrationDecisionAt(ctx, c.AbortJobID, at)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if committed {
		return nil, errMigrationV4CatalogState
	}
	cut, _, err := catalog.RecoverMigrationAt(ctx, c.AbortJobID, at)
	switch {
	case errors.Is(err, distribution.ErrMigrationAborted):
		return nil, nil
	case errors.Is(err, store.ErrKeyNotFound):
		return nil, errMigrationV4CatalogState
	case err != nil:
		return nil, errors.WithStack(err)
	}
	mutations, err := catalog.BuildMigrationAbortAt(ctx, at, cut)
	return mutations, errors.WithStack(err)
}

func migrationV4CatalogObserverMutations(mutations []*store.KVPairMutation) []*pb.Mutation {
	out := make([]*pb.Mutation, 0, len(mutations))
	for _, mutation := range mutations {
		op := pb.Op_PUT
		if mutation.Op == store.OpTypeDelete {
			op = pb.Op_DEL
		}
		out = append(out, &pb.Mutation{Key: mutation.Key, Value: mutation.Value, Op: op})
	}
	return out
}
