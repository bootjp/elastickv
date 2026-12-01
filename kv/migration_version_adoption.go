package kv

import (
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

func (f *kvFSM) migrationAdoptionAuthority(ctx context.Context, jobID uint64) (func(store.MVCCVersion, store.VersionRetirement) error, error) {
	active, err := MigrationVersionAdoptionEnabled(ctx, f.store)
	if err != nil || !active {
		return nil, err
	}
	view, err := readMigrationServingState(ctx, f.store)
	if err != nil {
		return nil, err
	}
	configuration := f.AppliedConfigurationIndex()
	return func(version store.MVCCVersion, retirement store.VersionRetirement) error {
		return verifyMigrationVersionAdoption(view, f.shardGroupID, jobID, configuration, version, retirement)
	}, nil
}

func verifyMigrationVersionAdoption(view store.MigrationServingState, groupID, jobID, configuration uint64, version store.MVCCVersion, retirement store.VersionRetirement) error {
	if retirement.GroupID != groupID || retirement.JobID == jobID || configuration == 0 {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	selector, err := decodeMigrationRetirementSelector(retirement.Selector)
	if err != nil {
		return err
	}
	version.KeyFamily = selector.GetKeyFamily()
	for _, key := range migrationAdoptionRouteKeys(version) {
		if err := verifyMigrationAdoptionKey(view, groupID, jobID, configuration, retirement.CommitCeiling, key); err != nil {
			return err
		}
	}
	return nil
}

func verifyMigrationAdoptionKey(view store.MigrationServingState, groupID, jobID, configuration, ceiling uint64, key []byte) error {
	proofs, err := migrationAdmissionRangeProofs(view, migrationApplyRange{key, nextScanCursor(key)})
	if err != nil || len(proofs) == 0 {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	for _, proof := range proofs {
		if !validMigrationAdoptionProof(proof, view, groupID, jobID, configuration, ceiling) {
			return errors.WithStack(store.ErrMigrationOwnership)
		}
	}
	return nil
}

func validMigrationAdoptionProof(proof migrationAdmissionProof, view store.MigrationServingState, groupID, jobID, configuration, ceiling uint64) bool {
	return proof.evidenceValid(view) && proof.Role == store.MigrationOwner && proof.Staged &&
		proof.LocalGroupID == groupID && proof.OwnerGroupID == groupID && proof.JobID == jobID &&
		proof.ConfigurationIndex == configuration && proof.WriteFloorKnown && proof.MinWriteTSExclusive > ceiling
}

func migrationAdoptionRouteKeys(version store.MVCCVersion) [][]byte {
	if version.KeyFamily == distribution.MigrationFamilyLegacyListMetaDelta {
		if version.Tombstone {
			return [][]byte{store.ExtractListUserKey(version.Key), store.ExtractLegacyListUserKeyFromDelta(version.Key)}
		}
		if store.IsListMetaDeltaValue(version.Value) {
			return [][]byte{store.ExtractLegacyListUserKeyFromDelta(version.Key)}
		}
		return [][]byte{store.ExtractListUserKey(version.Key)}
	}
	return [][]byte{RouteOwnershipKey(version.Key)}
}
