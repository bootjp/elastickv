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
	if err != nil && routeID != 0 {
		if bounds, ok := ctx.Value(generationScanBoundsKey{}).(generationScanBounds); ok && bounds.group == group && bounds.routeID == routeID {
			return generationOwnerForRange(view, group, routeID, bounds.start, bounds.end)
		}
		// A scoped legacy scan can also route by the embedded list key.
		// Match the caller's selected route in either namespace.
		if key, scan := legacyDeltaGenerationScan(start, end); scan {
			return legacyDeltaScanOwner(view, group, routeID, key)
		}
	}
	return p, err
}

func legacyDeltaScanOwner(view store.MigrationServingState, group, routeID uint64, key []byte) (store.MigrationOwnershipState, error) {
	if key != nil {
		return generationOwnerForRange(view, group, routeID, key, nextScanCursor(key))
	}
	return generationOwnerByRoute(view, group, routeID)
}

func generationOwnerByRoute(view store.MigrationServingState, group, routeID uint64) (store.MigrationOwnershipState, error) {
	var selected store.MigrationOwnershipState
	for _, owner := range view.Ownership {
		if owner.RouteID == routeID && owner.CatalogVersion > selected.CatalogVersion {
			selected = owner
		}
	}
	if selected.CatalogVersion == 0 {
		return store.MigrationOwnershipState{}, ErrRouteCutoverPending
	}
	return generationOwnerForRange(view, group, routeID, selected.RouteStart, selected.RouteEnd)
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
	if err != nil || !bytes.Equal(hash, p.DescriptorHash) || target.GroupID != p.LocalGroupID || target.RouteID != p.RouteID || target.MinWriteTSExclusive != p.MinWriteTSExclusive {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	if d.Cut.JobID != p.JobID || !matchesGenerationCommitReceipt(p, d.CommitVersion, hash) {
		return store.ErrMigrationOwnership
	}
	return nil
}

// Refreshes attest the same descriptor at a newer catalog version. The
// decision stays tied to the ownership operation that installed the route.
func matchesGenerationCommitReceipt(p store.MigrationOwnershipState, version uint64, hash []byte) bool {
	for _, receipt := range p.Receipts {
		if matchesGenerationPromotionReceipt(receipt, p.ConfigurationIndex, version, hash) {
			return true
		}
	}
	return false
}

func matchesGenerationPromotionReceipt(receipt store.MigrationOwnershipReceipt, configuration, version uint64, hash []byte) bool {
	return (receipt.Operation == store.MigrationOwnershipClear || receipt.Operation == store.MigrationOwnershipAcquire) &&
		!receipt.Staged && receipt.CatalogVersion == version && receipt.ConfigurationIndex == configuration &&
		receipt.AppliedIndex != 0 && bytes.Equal(receipt.DescriptorHash, hash)
}

func generationFromCommit(ctx context.Context, st store.RaftControlMetadataStore, codec v4.Codec, p store.MigrationOwnershipState, d distribution.MigrationDecision, start, end []byte) (store.GenerationBinding, error) {
	if err := verifyGenerationTarget(p, d); err != nil {
		return store.GenerationBinding{}, err
	}
	entry, seal, err := committedBracket(d, start, end)
	if err != nil {
		return store.GenerationBinding{}, err
	}
	lineage, err := generationTargetLineage(ctx, st, p)
	if err != nil {
		return store.GenerationBinding{}, err
	}
	return generationBracketBinding(ctx, st, codec, p, d, entry, seal, lineage)
}

func generationBracketBinding(ctx context.Context, st store.RaftControlMetadataStore, codec v4.Codec, p store.MigrationOwnershipState, d distribution.MigrationDecision, entry distribution.MigrationV4ManifestEntry, seal distribution.MigrationSeal, lineage []byte) (store.GenerationBinding, error) {
	target := d.Target()
	raw, capacity, err := store.StoredGeneration(ctx, st, p.JobID, entry.BracketID, seal.Header)
	if err != nil {
		return store.GenerationBinding{}, errors.WithStack(err)
	}
	var auth v4.AuthenticatedHeader
	if err := codec.DecodeAuthenticatedHeader(raw, &auth); err != nil {
		return store.GenerationBinding{}, errors.WithStack(err)
	}
	projection := &store.MigrationV4BracketProjection{Header: auth.Header}
	if entry.Family != distribution.MigrationFamilyLegacyListMetaDelta {
		projection.SelectKey = func(k []byte) (bool, error) {
			return entry.ContainsRoutedKey(k, target.Start, target.End, routeFilterKey), nil
		}
	}
	verify := func(a *v4.AuthenticatedHeader) error {
		return verifyCommittedHeader(a.Header, d, entry, lineage)
	}
	return store.GenerationBinding{RouteID: p.RouteID, Floor: p.MinWriteTSExclusive, Group: p.LocalGroupID, Header: raw, HeaderDigest: seal.Header, SealDigest: seal.Seal, Capacity: capacity, Authority: store.MigrationV4TransferAuthority{Codec: codec, Projection: projection, VerifyHeader: verify}}, nil
}

func generationTargetLineage(ctx context.Context, st store.RaftControlMetadataStore, p store.MigrationOwnershipState) ([]byte, error) {
	policy, activation, err := store.ReadRoutePolicy(ctx, st)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if policy.Identity.Group != p.LocalGroupID || policy.Configuration.Index != p.ConfigurationIndex || p.AppliedIndex <= activation {
		return nil, store.ErrMigrationOwnership
	}
	return policy.Identity.Cluster[:], nil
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

var errGenerationScanSpansBrackets = errors.Wrap(store.ErrMigrationOwnership, "scan has no single export bracket")

func committedBracket(d distribution.MigrationDecision, start, end []byte) (distribution.MigrationV4ManifestEntry, distribution.MigrationSeal, error) {
	m, err := distribution.PlanMigrationV4Manifest(d.Cut.Source.Start, d.Cut.Source.End)
	if err != nil {
		return distribution.MigrationV4ManifestEntry{}, distribution.MigrationSeal{}, errors.WithStack(err)
	}
	_, legacyDeltaScan := legacyDeltaGenerationScan(start, end)
	entries := m.Entries()
	for _, e := range entries {
		if e.Disposition != distribution.MigrationV4Export || !generationBracketStartsAt(e, start, legacyDeltaScan) {
			continue
		}
		if !generationBracketContainsEnd(e, end) {
			continue
		}
		if generationBracketNeedsMerge(e, entries, start, end) {
			break
		}
		for _, seal := range d.Exports {
			if seal.BracketID == e.BracketID {
				return e, seal, nil
			}
		}
	}
	return distribution.MigrationV4ManifestEntry{}, distribution.MigrationSeal{}, errGenerationScanSpansBrackets
}

func generationBracketContainsEnd(entry distribution.MigrationV4ManifestEntry, end []byte) bool {
	return len(entry.End) == 0 || (len(end) > 0 && bytes.Compare(end, entry.End) <= 0)
}

// User rows exclude internal families. List metadata also excludes raw keys
// whose ownership must be resolved with the legacy alias bracket.
func generationBracketNeedsMerge(entry distribution.MigrationV4ManifestEntry, entries []distribution.MigrationV4ManifestEntry, start, end []byte) bool {
	if bytes.Equal(end, nextScanCursor(start)) {
		return false
	}
	if entry.Family != distribution.MigrationFamilyUser {
		return false
	}
	for _, other := range entries {
		if other.Family == entry.Family || other.Family == distribution.MigrationFamilyTxnMeta ||
			other.Disposition != distribution.MigrationV4Export {
			continue
		}
		if scanBoundsOverlap(start, end, other.Start, normalizedRouteScanEnd(other.End)) {
			return true
		}
	}
	return false
}

func scanBoundsOverlap(start, end, otherStart, otherEnd []byte) bool {
	return (len(end) == 0 || bytes.Compare(otherStart, end) < 0) &&
		(len(otherEnd) == 0 || bytes.Compare(start, otherEnd) < 0)
}

// Legacy list deltas share a byte prefix with list metadata. Only a
// recognized scan interval bypasses the complete-key family check.
func legacyDeltaGenerationScan(start, end []byte) ([]byte, bool) {
	if !isLegacyListDeltaScan(start) || bytes.Compare(start, end) >= 0 || bytes.Equal(end, nextScanCursor(start)) {
		return nil, false
	}
	family := []byte(store.LegacyListMetaDeltaPrefix)
	familyEnd := store.PrefixScanEnd(family)
	if bytes.Equal(end, familyEnd) || (bytes.Equal(start, family) && bytes.Compare(end, familyEnd) <= 0) {
		return nil, true
	}
	key := legacyDeltaGenerationScanKey(start)
	if key == nil || bytes.Compare(end, store.PrefixScanEnd(store.LegacyListMetaDeltaScanPrefix(key))) > 0 {
		return nil, false
	}
	return key, true
}

func legacyDeltaGenerationScanKey(start []byte) []byte {
	if key := store.ExtractLegacyListUserKeyFromDeltaScanPrefix(start); key != nil {
		return key
	}
	if key := store.ExtractLegacyListUserKeyFromDelta(start); key != nil {
		return key
	}
	if len(start) > 0 && start[len(start)-1] == 0 {
		return store.ExtractLegacyListUserKeyFromDelta(start[:len(start)-1])
	}
	return nil
}

func generationBracketStartsAt(e distribution.MigrationV4ManifestEntry, start []byte, legacyDeltaScan bool) bool {
	if legacyDeltaScan {
		return e.Family == distribution.MigrationFamilyLegacyListMetaDelta && bytes.Compare(start, e.Start) >= 0
	}
	return e.ContainsRawKey(start)
}
