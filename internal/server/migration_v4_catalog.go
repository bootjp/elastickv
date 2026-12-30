package server

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

func v4CatalogMetadata(st store.MVCCStore) (store.RaftControlMetadataStore, bool) {
	meta, ok := st.(store.RaftControlMetadataStore)
	return meta, ok
}

// A terminal proposal must read the term and propose on the same engine.
type v4CatalogTerminalEngine interface {
	raftengine.Engine
	raftengine.TermFencedProposer
}

func v4CatalogTerminalOwner(runtime *clusterbootstrap.GroupRuntime) (v4CatalogTerminalEngine, store.RaftControlMetadataStore, bool) {
	engine, ok := runtime.SnapshotEngine().(v4CatalogTerminalEngine)
	meta, hasMeta := v4CatalogMetadata(runtime.Store)
	return engine, meta, ok && hasMeta && runtime.BootstrapDomain != nil
}

// proposeV4CatalogReservation runs on the protected catalog owner. The
// caller retains the intent until this operation is resolved from the catalog.
func proposeV4CatalogReservation(ctx context.Context, runtime *clusterbootstrap.GroupRuntime, proposer raftengine.TermFencedProposer,
	intent kv.MigrationV4CatalogCommand, operation raftbootstrap.OperationID, job uint64,
) (cut distribution.MigrationCut, err error) {
	engine := runtime.SnapshotEngine()
	if engine == nil || runtime.BootstrapDomain == nil || !validV4ReservationProposal(intent, operation, job) {
		return cut, errors.WithStack(distribution.ErrMigrationDecision)
	}
	st, ok := v4CatalogMetadata(runtime.Store)
	if !ok {
		return cut, errors.WithStack(store.ErrNotSupported)
	}
	owned, op, err := runtime.BootstrapDomain.Admission.Begin(ctx, raftadmission.Catalog)
	if err != nil {
		return cut, errors.WithStack(err)
	}
	defer op.CancelAndJoin()
	cut, err = applyV4CatalogReservation(owned, engine, proposer, runtime.Store, st, intent, operation, job)
	if err != nil {
		return cut, err
	}
	if err := op.Finish(); err != nil {
		return distribution.MigrationCut{}, errors.WithStack(err)
	}
	return cut, nil
}

func validV4ReservationProposal(intent kv.MigrationV4CatalogCommand, operation raftbootstrap.OperationID, job uint64) bool {
	return intent.AbortJobID == 0 && intent.Commit == nil && operation != (raftbootstrap.OperationID{}) && job != 0
}

func applyV4CatalogReservation(ctx context.Context, engine raftengine.Engine, proposer raftengine.TermFencedProposer,
	st store.MVCCStore, meta store.RaftControlMetadataStore, intent kv.MigrationV4CatalogCommand,
	operation raftbootstrap.OperationID, job uint64,
) (distribution.MigrationCut, error) {
	var empty distribution.MigrationCut
	term, err := v4CatalogReadTerm(ctx, engine)
	if err != nil {
		return empty, err
	}
	inner, err := kv.MarshalMigrationV4CatalogCommand(intent)
	if err != nil {
		return empty, errors.WithStack(err)
	}
	applied, err := kv.VerifyV4CatalogOperation(ctx, meta, operation, inner)
	if err != nil {
		return empty, errors.WithStack(err)
	}
	if !applied {
		witness, err := v4CatalogReservationWitness(ctx, st, meta, intent.CommitTS, job)
		if err != nil {
			return empty, err
		}
		cmd := raftbootstrap.GuardedCommand{Kind: raftbootstrap.ControlGuardedCatalog, Witness: witness, OperationID: operation, Inner: inner}
		if err := applyV4CatalogIntent(ctx, proposer, term, cmd); err != nil {
			return empty, err
		}
	}
	return resolvePendingV4CatalogReservation(ctx, st, intent, job)
}

func v4CatalogReadTerm(ctx context.Context, engine raftengine.Engine) (uint64, error) {
	term := engine.Status().Term
	if term == 0 {
		return 0, errors.WithStack(raftengine.ErrStaleAdmissionTerm)
	}
	if _, err := engine.LinearizableRead(ctx); err != nil {
		return 0, errors.WithStack(err)
	}
	if engine.Status().Term != term {
		return 0, errors.WithStack(raftengine.ErrStaleAdmissionTerm)
	}
	return term, nil
}

func resolvePendingV4CatalogReservation(ctx context.Context, st store.MVCCStore, intent kv.MigrationV4CatalogCommand,
	job uint64,
) (distribution.MigrationCut, error) {
	catalog := distribution.NewCatalogStore(st, distribution.WithCatalogRouteDescriptorV2Writes(true))
	cut, decision, err := catalog.RecoverMigrationAt(ctx, job, st.LastCommitTS())
	if err != nil || decision != nil || cut.Version != intent.ExpectedVersion+1 ||
		cut.TargetGroup != intent.TargetGroupID || !bytes.Equal(cut.Source.Start, intent.SplitKey) {
		return distribution.MigrationCut{}, errors.Join(distribution.ErrMigrationDecision, err)
	}
	return cut, nil
}

func v4CatalogReservationWitness(ctx context.Context, st store.MVCCStore, meta store.RaftControlMetadataStore,
	commitTS, job uint64,
) (raftbootstrap.Witness, error) {
	policy, _, err := store.ReadRoutePolicy(ctx, meta)
	if err != nil {
		return raftbootstrap.Witness{}, errors.WithStack(err)
	}
	at := st.LastCommitTS()
	if at >= commitTS {
		return raftbootstrap.Witness{}, errors.WithStack(distribution.ErrMigrationDecision)
	}
	id, err := distribution.NewCatalogStore(st).NextProtectedMigrationV4JobID(ctx, at)
	if err != nil || id != job {
		return raftbootstrap.Witness{}, errors.Join(distribution.ErrMigrationDecision, err)
	}
	witness, err := policy.Witness()
	return witness, errors.WithStack(err)
}

var errV4CatalogRejected = errors.New("protected catalog rejected migration intent")

func applyV4CatalogIntent(ctx context.Context, proposer raftengine.TermFencedProposer, term uint64,
	command raftbootstrap.GuardedCommand,
) error {
	payload, err := kv.EncodeGuardedBootstrapCommand(command)
	if err != nil {
		return errors.WithStack(err)
	}
	result, err := proposer.ProposeIfTerm(ctx, term, payload)
	return checkV4CatalogProposalResult(command, result, err)
}

func checkV4CatalogProposalResult(command raftbootstrap.GuardedCommand, result *raftengine.ProposalResult, err error) error {
	if errors.IsAny(err, raftengine.ErrNotLeader, raftengine.ErrStaleAdmissionTerm, raftengine.ErrNativeAdmissionDenied) {
		return errors.Join(distribution.ErrMigrationDecision, err)
	}
	if err != nil || result == nil {
		return errors.Join(distribution.ErrMigrationDecision, kv.ErrTransactionOutcomeUnknown, err)
	}
	receipt, ok := result.Response.(raftbootstrap.GuardedReceipt)
	if !ok || receipt.OperationID != command.OperationID || receipt.Witness != command.Witness {
		return errors.Join(distribution.ErrMigrationDecision, kv.ErrTransactionOutcomeUnknown)
	}
	if receipt.Verdict != raftbootstrap.GuardedReceiptApplied {
		return errors.Join(distribution.ErrMigrationDecision, errV4CatalogRejected)
	}
	return nil
}

// proposeV4CatalogCommit must receive independent applied views from both
// groups. The guarded command publishes the COMMIT and route in one entry.
func proposeV4CatalogCommit(ctx context.Context, runtime *clusterbootstrap.GroupRuntime, intent kv.MigrationV4CatalogCommand,
	operation raftbootstrap.OperationID,
) (distribution.MigrationDecision, error) {
	var decision distribution.MigrationDecision
	engine, meta, ok := v4CatalogTerminalOwner(runtime)
	if !ok || intent.Commit == nil || operation == (raftbootstrap.OperationID{}) {
		return decision, errors.WithStack(distribution.ErrMigrationDecision)
	}
	owned, op, err := runtime.BootstrapDomain.Admission.Begin(ctx, raftadmission.Catalog)
	if err != nil {
		return decision, errors.WithStack(err)
	}
	defer op.CancelAndJoin()
	if err := applyV4CatalogTerminal(owned, engine, meta, intent, operation); err != nil {
		return decision, err
	}
	decision, err = readV4CatalogCommit(owned, runtime.Store, intent.Commit.Source.Cut.JobID)
	if err != nil {
		return decision, err
	}
	if err := op.Finish(); err != nil {
		return decision, errors.WithStack(err)
	}
	return decision, nil
}

// proposeV4CatalogAbort submits ABORT through the same guarded lane as
// COMMIT. Only a committed catalog ABORT can authorize participant rollback.
func proposeV4CatalogAbort(ctx context.Context, runtime *clusterbootstrap.GroupRuntime, intent kv.MigrationV4CatalogCommand,
	operation raftbootstrap.OperationID,
) (distribution.MigrationAbort, error) {
	var empty distribution.MigrationAbort
	engine, meta, ok := v4CatalogTerminalOwner(runtime)
	if !ok || intent.AbortJobID == 0 || operation == (raftbootstrap.OperationID{}) {
		return empty, errors.WithStack(distribution.ErrMigrationDecision)
	}
	owned, op, err := runtime.BootstrapDomain.Admission.Begin(ctx, raftadmission.Catalog)
	if err != nil {
		return empty, errors.WithStack(err)
	}
	defer op.CancelAndJoin()
	if err := applyV4CatalogTerminal(owned, engine, meta, intent, operation); err != nil {
		return empty, err
	}
	decision, err := readV4CatalogAbort(owned, runtime.Store, intent.AbortJobID)
	if err != nil {
		return empty, err
	}
	if err := clusterbootstrap.FinishBootstrapIngress(op, nil); err != nil {
		return empty, errors.WithStack(err)
	}
	return decision, nil
}

func readV4CatalogAbort(ctx context.Context, st store.MVCCStore, job uint64) (distribution.MigrationAbort, error) {
	catalog := distribution.NewCatalogStore(st, distribution.WithCatalogRouteDescriptorV2Writes(true))
	decision, found, err := catalog.MigrationAbortAt(ctx, job, st.LastCommitTS())
	if err != nil || !found {
		return distribution.MigrationAbort{}, errors.Join(distribution.ErrMigrationDecision, err)
	}
	return decision, nil
}

func readV4CatalogCommit(ctx context.Context, st store.MVCCStore, job uint64) (distribution.MigrationDecision, error) {
	catalog := distribution.NewCatalogStore(st, distribution.WithCatalogRouteDescriptorV2Writes(true))
	_, committed, err := catalog.RecoverMigrationAt(ctx, job, st.LastCommitTS())
	if err != nil || committed == nil {
		return distribution.MigrationDecision{}, errors.Join(distribution.ErrMigrationDecision, err)
	}
	return *committed, nil
}

func applyV4CatalogTerminal(ctx context.Context, engine v4CatalogTerminalEngine,
	meta store.RaftControlMetadataStore, intent kv.MigrationV4CatalogCommand, operation raftbootstrap.OperationID,
) error {
	term, err := v4CatalogReadTerm(ctx, engine)
	if err != nil {
		return err
	}
	inner, err := kv.MarshalMigrationV4CatalogCommand(intent)
	if err != nil {
		return errors.WithStack(err)
	}
	applied, err := kv.VerifyV4CatalogOperation(ctx, meta, operation, inner)
	if err != nil || applied {
		return errors.WithStack(err)
	}
	policy, _, err := store.ReadRoutePolicy(ctx, meta)
	if err != nil {
		return errors.WithStack(err)
	}
	witness, err := policy.Witness()
	if err != nil {
		return errors.WithStack(err)
	}
	cmd := raftbootstrap.GuardedCommand{Kind: raftbootstrap.ControlGuardedCatalog, Witness: witness, OperationID: operation, Inner: inner}
	return applyV4CatalogIntent(ctx, engine, term, cmd)
}
