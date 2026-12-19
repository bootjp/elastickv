package kv

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// AppliedGenerationLookup receives the actual store on each invocation.
// Startup replay and snapshot verification may use a different database.
func AppliedGenerationLookup(codec v4.Codec) GenerationLookup {
	return func(ctx context.Context, st store.MVCCStore, group, routeID uint64, start, end []byte) (store.GenerationBinding, error) {
		meta, ok := st.(store.RaftControlMetadataStore)
		if !ok || codec == nil {
			return store.GenerationBinding{}, ErrVersionCASUnavailable
		}
		owner, err := generationOwner(ctx, st, group, routeID, start, end)
		if err != nil {
			return store.GenerationBinding{}, err
		}
		d, err := distribution.ParticipantCommit(ctx, meta, owner.JobID)
		if err != nil {
			return store.GenerationBinding{}, errors.WithStack(err)
		}
		return generationFromCommit(ctx, meta, codec, owner, d, start, end)
	}
}

func generationOwner(ctx context.Context, st store.MVCCStore, group, routeID uint64, start, end []byte) (store.MigrationOwnershipState, error) {
	view, err := readMigrationServingState(ctx, st)
	if err != nil {
		return store.MigrationOwnershipState{}, err
	}
	lo, hi := readinessRouteRangeForScan(start, end)
	p, err := generationOwnerForRange(view, group, routeID, lo, hi)
	if err != nil && routeID != 0 && isLegacyDeltaGenerationScan(start, end) {
		// A scoped legacy scan can also route by the embedded list key.
		// Match the caller's selected route in either namespace.
		if key := store.ExtractLegacyListUserKeyFromDeltaScanPrefix(start); key != nil {
			return generationOwnerForRange(view, group, routeID, key, nextScanCursor(key))
		}
	}
	return p, err
}

func generationOwnerForRange(view store.MigrationServingState, group, routeID uint64, lo, hi []byte) (store.MigrationOwnershipState, error) {
	proofs, err := migrationAdmissionRangeProofs(view, migrationApplyRange{lo, hi})
	if err != nil || len(proofs) != 1 || proofs[0].partition != nil {
		return store.MigrationOwnershipState{}, errors.Join(ErrRouteCutoverPending, err)
	}
	p := proofs[0].MigrationOwnershipState
	if p.Role != store.MigrationOwner || p.LocalGroupID != group || p.Staged || p.OwnerGroupID != group ||
		(routeID != 0 && p.RouteID != routeID) {
		return store.MigrationOwnershipState{}, ErrRouteCutoverPending
	}
	return p, nil
}

func verifyGenerationTarget(p store.MigrationOwnershipState, d distribution.MigrationDecision) error {
	target := d.Target()
	hash, err := distribution.OwnershipPartitionDescriptorHash(target)
	if err != nil || !bytes.Equal(hash, p.DescriptorHash) || target.GroupID != p.LocalGroupID || d.CommitVersion != p.CatalogVersion || target.RouteID != p.RouteID || target.MinWriteTSExclusive != p.MinWriteTSExclusive {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	return nil
}

func generationFromCommit(ctx context.Context, st store.RaftControlMetadataStore, codec v4.Codec, p store.MigrationOwnershipState, d distribution.MigrationDecision, start, end []byte) (store.GenerationBinding, error) {
	if err := verifyGenerationTarget(p, d); err != nil {
		return store.GenerationBinding{}, err
	}
	target := d.Target()
	entry, seal, err := committedBracket(d, start, end)
	if err != nil {
		return store.GenerationBinding{}, err
	}
	raw, capacity, err := store.StoredGeneration(ctx, st, p.JobID, entry.BracketID, seal.Header)
	if err != nil {
		return store.GenerationBinding{}, errors.WithStack(err)
	}
	var auth v4.AuthenticatedHeader
	if err := codec.DecodeAuthenticatedHeader(raw, &auth); err != nil {
		return store.GenerationBinding{}, errors.WithStack(err)
	}
	policy, activation, err := store.ReadRoutePolicy(ctx, st)
	if err != nil {
		return store.GenerationBinding{}, errors.WithStack(err)
	}
	if policy.Identity.Group != p.LocalGroupID || policy.Configuration.Index != p.ConfigurationIndex || p.AppliedIndex <= activation {
		return store.GenerationBinding{}, store.ErrMigrationOwnership
	}
	projection := &store.MigrationV4BracketProjection{Header: auth.Header}
	if entry.Family != distribution.MigrationFamilyLegacyListMetaDelta {
		projection.SelectKey = func(k []byte) (bool, error) {
			return entry.ContainsRoutedKey(k, target.Start, target.End, routeFilterKey), nil
		}
	}
	verify := func(a *v4.AuthenticatedHeader) error {
		return verifyCommittedHeader(a.Header, d, entry, policy.Identity.Cluster[:])
	}
	return store.GenerationBinding{RouteID: p.RouteID, Floor: p.MinWriteTSExclusive, Group: p.LocalGroupID, Header: raw, HeaderDigest: seal.Header, SealDigest: seal.Seal, Capacity: capacity, Authority: store.MigrationV4TransferAuthority{Codec: codec, Projection: projection, VerifyHeader: verify}}, nil
}

func verifyCommittedHeader(h *v4.JobHeader, d distribution.MigrationDecision, e distribution.MigrationV4ManifestEntry, lineage []byte) error {
	c := d.Cut
	if h == nil || h.JobID != c.JobID || h.BracketID != e.BracketID || h.SourceGroupID != c.Source.GroupID || h.TargetGroupID != c.TargetGroup || h.FencedCut != c.FenceTS || !bytes.Equal(h.TargetLineage, lineage) {
		return store.ErrMigrationOwnership
	}
	if !bytes.Equal(h.PhysicalStart, e.Start) || !bytes.Equal(h.PhysicalEnd, e.End) {
		return store.ErrMigrationOwnership
	}
	return nil
}

func committedBracket(d distribution.MigrationDecision, start, end []byte) (distribution.MigrationV4ManifestEntry, distribution.MigrationSeal, error) {
	m, err := distribution.PlanMigrationV4Manifest(d.Cut.Source.Start, d.Cut.Source.End)
	if err != nil {
		return distribution.MigrationV4ManifestEntry{}, distribution.MigrationSeal{}, errors.WithStack(err)
	}
	legacyDeltaScan := isLegacyDeltaGenerationScan(start, end)
	for _, e := range m.Entries() {
		if e.Disposition != distribution.MigrationV4Export || !generationBracketStartsAt(e, start, legacyDeltaScan) {
			continue
		}
		if len(e.End) != 0 && (len(end) == 0 || bytes.Compare(end, e.End) > 0) {
			continue
		}
		for _, seal := range d.Exports {
			if seal.BracketID == e.BracketID {
				return e, seal, nil
			}
		}
	}
	return distribution.MigrationV4ManifestEntry{}, distribution.MigrationSeal{}, store.ErrMigrationOwnership
}

// Legacy list deltas share a byte prefix with list metadata. Only a
// recognized scan interval bypasses the complete-key family check.
func isLegacyDeltaGenerationScan(start, end []byte) bool {
	if !isLegacyListDeltaScan(start) || len(end) == 0 || bytes.Equal(end, nextScanCursor(start)) {
		return false
	}
	if isBroadLegacyListDeltaScan(start) && !bytes.Equal(start, []byte(store.LegacyListMetaDeltaPrefix)) {
		return false
	}
	return bytes.Compare(start, end) < 0 && bytes.Compare(end, store.PrefixScanEnd(bytes.Clone(start))) <= 0
}

func generationBracketStartsAt(e distribution.MigrationV4ManifestEntry, start []byte, legacyDeltaScan bool) bool {
	if legacyDeltaScan {
		return e.Family == distribution.MigrationFamilyLegacyListMetaDelta && bytes.Compare(start, e.Start) >= 0
	}
	return e.ContainsRawKey(start)
}
