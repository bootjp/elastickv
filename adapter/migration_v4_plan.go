package adapter

import (
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// The persisted job bit alone cannot attest a drained lock bracket. Both
// independently read PREPAREs must cover the planner's exact lock bracket.
func preparedTransferPlan(c distribution.V4PrepareCut, d store.V4PrepareDecision, source, target store.V4PreparedCut) ([]*migrationV4Descriptor, error) {
	if _, err := c.EncodeDecision(d); err != nil {
		return nil, errors.WithStack(err)
	}
	manifest, err := distribution.PlanMigrationV4Manifest(c.Route.Start, c.Route.End)
	if err != nil || d.Manifest != manifest.Digest() {
		return nil, errors.Join(errV4Authority, err)
	}
	const locks = uint64(distribution.MigrationFamilyTxnLock)
	entries := manifest.Entries()
	left, right, err := d.V4TransferHolds(source, target, c.Route.MinWriteTSExclusive, locks)
	if err != nil {
		return nil, errors.Join(errV4Authority, err)
	}
	p := migrationV4OpenProof{
		Job: c.Job, Route: c.Route, SourceHold: left, TargetHold: right,
		Binding: &migrationV4FenceBinding{
			JobID: d.JobID, CatalogVersion: d.CatalogVersion, Cut: d.Cut, Generation: d.OwnershipGeneration,
			RouteHash: d.ChildHash[:], SourceHoldID: migrationV4HoldID(left), TargetHoldID: migrationV4HoldID(right),
			ManifestDigest: d.Manifest, DrainedBracketID: locks,
		},
	}
	return p.transferDescriptors(entries)
}

// Called after partition verification, not as an alternative to checking
// ownership. Resolver-only checkpoints must be present but never exported.
func (p *migrationV4OpenProof) transferDescriptors(entries []distribution.MigrationV4ManifestEntry) ([]*migrationV4Descriptor, error) {
	if !p.hasDrainedFence() || !p.matchesFencedRoute() || !p.matchesHoldRanges() || !p.coversChunkBlobHistory() {
		return nil, errV4Authority
	}
	brackets, err := p.scheduledExports(entries)
	if err != nil || len(brackets) == 0 {
		return nil, errors.Join(errV4Authority, err)
	}
	var plan []*migrationV4Descriptor
	for _, b := range brackets {
		desc, err := p.buildDescriptor(b, p.Binding.RouteHash)
		if err != nil {
			return nil, err
		}
		plan = append(plan, desc)
	}
	return plan, nil
}
