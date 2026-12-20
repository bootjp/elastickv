package kv

import (
	"context"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

func (f *kvFSM) applyOnePhaseMutations(ctx context.Context, muts []*store.KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	apply := func(ctx context.Context) error {
		return errors.WithStack(f.store.ApplyMutationsRaftAtFenced(ctx, muts, readKeys, startTS, commitTS, f.pendingApplyIdx))
	}
	activation, scoped := ctx.Value(generationOnePhaseKey{}).(uint64)
	if !scoped {
		return apply(ctx)
	}
	applier, ok := f.store.(store.RaftEntryApplier)
	if !ok || f.pendingApplyIdx == 0 {
		return errAppliedGenerationUnavailable
	}
	var verdict error
	err := applier.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(tx context.Context) error {
		bound, err := f.bindGenerationConflicts(tx, activation, muts, readKeys)
		if err != nil {
			return errors.Join(errAppliedGenerationUnavailable, err)
		}
		err = apply(bound)
		if isRawApplyVerdict(err) {
			// An enclosing operation can persist the conflict as its receipt.
			// Returning the verdict from a nested entry would fail the batch.
			verdict = err
			return nil
		}
		return err
	})
	if err != nil {
		return errors.WithStack(errors.Join(errAppliedGenerationUnavailable, err))
	}
	return verdict
}

func (f *kvFSM) bindGenerationConflicts(ctx context.Context, activation uint64, muts []*store.KVPairMutation, readKeys [][]byte) (context.Context, error) {
	st, ok := f.store.(store.RaftControlMetadataStore)
	if !ok || f.generationLookup == nil {
		return nil, errAppliedGenerationUnavailable
	}
	view, err := readMigrationServingState(ctx, f.store)
	if err != nil {
		return nil, err
	}
	keys := append([][]byte(nil), readKeys...)
	for _, m := range muts {
		keys = append(keys, m.Key)
	}
	bindings, err := f.generationConflictBindings(ctx, view, activation, keys)
	if err != nil {
		return nil, err
	}
	if len(bindings) == 0 {
		// A superseded generation can still require the dedicated frame for
		// legacy replay compatibility. Every current owner may use live MVCC.
		return ctx, nil
	}
	bound, err := store.BindGenerationConflicts(ctx, st, bindings)
	return bound, errors.WithStack(err)
}

func (f *kvFSM) generationConflictBindings(ctx context.Context, view store.MigrationServingState, activation uint64, keys [][]byte) ([]store.GenerationConflictBinding, error) {
	var bindings []store.GenerationConflictBinding
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if _, duplicate := seen[string(key)]; duplicate || isTxnInternalKey(key) {
			continue
		}
		seen[string(key)] = struct{}{}
		binding, selected, err := f.generationConflictBinding(ctx, view, activation, key)
		if err != nil {
			return nil, err
		}
		if selected {
			bindings = append(bindings, binding)
		}
	}
	return bindings, nil
}

func (f *kvFSM) generationConflictBinding(ctx context.Context, view store.MigrationServingState, activation uint64, key []byte) (store.GenerationConflictBinding, bool, error) {
	end := nextScanCursor(key)
	start, limit := readinessRouteRangeForScan(key, end)
	proofs, err := migrationAdmissionRangeProofs(view, migrationApplyRange{start, limit})
	if err != nil || len(proofs) > 1 {
		return store.GenerationConflictBinding{}, false, errors.Join(errAppliedGenerationUnavailable, err)
	}
	if len(proofs) == 0 || !promotedGenerationMutationOwner(proofs[0], f.shardGroupID, activation) {
		return store.GenerationConflictBinding{}, false, nil
	}
	owner := proofs[0]
	b, err := f.generationLookup(ctx, f.store, f.shardGroupID, owner.RouteID, key, end)
	if err != nil || b.Group != f.shardGroupID || b.RouteID != owner.RouteID || b.Floor != owner.MinWriteTSExclusive {
		return store.GenerationConflictBinding{}, false, errors.Join(errAppliedGenerationUnavailable, err)
	}
	return store.GenerationConflictBinding{Key: key, GenerationBinding: b}, true, nil
}
