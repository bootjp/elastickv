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

// proposeV4CatalogReservation runs on the protected catalog owner. The
// caller retains the intent until this operation is resolved from the catalog.
func proposeV4CatalogReservation(ctx context.Context, runtime *clusterbootstrap.GroupRuntime, proposer raftengine.TermFencedProposer,
	intent kv.MigrationV4CatalogCommand, operation raftbootstrap.OperationID, job uint64,
) (cut distribution.MigrationCut, err error) {
	engine := runtime.SnapshotEngine()
	if engine == nil || runtime.BootstrapDomain == nil || intent.AbortJobID != 0 ||
		operation == (raftbootstrap.OperationID{}) || job == 0 {
		return cut, errors.WithStack(distribution.ErrMigrationDecision)
	}
	st, ok := runtime.Store.(store.RaftControlMetadataStore)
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
	raw, err := st.GetAt(ctx, distribution.CatalogNextSplitJobIDKey(), at)
	if err != nil {
		return raftbootstrap.Witness{}, errors.WithStack(err)
	}
	id, err := distribution.DecodeCatalogNextSplitJobID(raw)
	if err != nil || id != job {
		return raftbootstrap.Witness{}, errors.Join(distribution.ErrMigrationDecision, err)
	}
	witness, err := policy.Witness()
	return witness, errors.WithStack(err)
}

func applyV4CatalogIntent(ctx context.Context, proposer raftengine.TermFencedProposer, term uint64,
	command raftbootstrap.GuardedCommand,
) error {
	payload, err := kv.EncodeGuardedBootstrapCommand(command)
	if err != nil {
		return errors.WithStack(err)
	}
	result, err := proposer.ProposeIfTerm(ctx, term, payload)
	if err != nil || result == nil {
		return errors.Join(distribution.ErrMigrationDecision, err)
	}
	receipt, ok := result.Response.(raftbootstrap.GuardedReceipt)
	if !ok || receipt.OperationID != command.OperationID || receipt.Witness != command.Witness || receipt.Verdict != raftbootstrap.GuardedReceiptApplied {
		return errors.WithStack(distribution.ErrMigrationDecision)
	}
	return nil
}
