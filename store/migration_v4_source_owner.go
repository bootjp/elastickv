package store

import (
	"bytes"

	"github.com/cockroachdb/pebble/v2"
)

// A target's hold protects private staging, not the public child. Only the
// source must still own the fenced range when its PREPARE is recovered.
func (s *pebbleStore) verifyV4SourceOwner(view pebble.Reader, receipt v4ParticipantReceipt) error {
	if receipt.Prepare.Role != v4SourceRole {
		return nil
	}
	ledger, err := s.readMigrationOwnershipFrom(view)
	if err != nil {
		return err
	}
	partitions, err := s.readMigrationOwnershipPartitionsFrom(view)
	if err != nil {
		return err
	}
	return receipt.checkSourceOwner(ledger, partitions)
}

func (r v4ParticipantReceipt) checkSourceOwner(ledger []MigrationOwnershipState, partitions MigrationOwnershipPartitionState) error {
	p := r.Prepare
	candidates, err := partitionCandidates(partitions, ledger)
	if err != nil {
		return err
	}
	expected := MigrationOwnershipPartition{RouteStart: p.ChildStart, RouteEnd: p.ChildEnd}
	found := false
	for _, c := range candidates {
		if !rangesOverlap(c.partition, expected) {
			continue
		}
		// Unknown legacy evidence is a negative witness even when older.
		if !validV4OwnerCandidate(partitions, c) {
			return errV4ParticipantEvidence
		}
		if c.partition.CatalogVersion < p.CatalogVersion {
			continue
		}
		if found || !r.matchesSourceOwner(c.partition) {
			return errV4ParticipantEvidence
		}
		found = true
	}
	if !found {
		return errV4ParticipantEvidence
	}
	return nil
}

func validV4OwnerCandidate(partitions MigrationOwnershipPartitionState, c partitionCandidate) bool {
	if c.reference.LegacyJobID != 0 {
		return len(c.reference.AttestationHash) != 0
	}
	return MigrationOwnershipPartitionEvidenceValid(partitions, c.partition)
}

// An adopted job's original ledger row survives partition refresh. Compare
// the current serving attestation, including its immutable acquisition origin.
func (r v4ParticipantReceipt) matchesSourceOwner(o MigrationOwnershipPartition) bool {
	p := r.Prepare
	return o.SourceTrackerVersion != 0 && validPartitionSource(o) &&
		o.MigrationJobID == p.JobID && o.LocalGroupID == p.Source.Group && o.OwnerGroupID == p.Source.Group &&
		o.Generation == p.OwnershipGeneration && o.ConfigurationIndex == p.ConfigurationIndex &&
		o.CatalogVersion == p.CatalogVersion && o.AppliedIndex < r.Index && p.matchesOwnerBounds(o)
}

func (p v4ParticipantPrepare) matchesOwnerBounds(o MigrationOwnershipPartition) bool {
	return o.RouteID == p.ChildRouteID && o.ParentRouteID == p.ParentRouteID && bytes.Equal(o.DescriptorHash, p.ChildHash[:]) &&
		bytes.Equal(o.RouteStart, p.ChildStart) && bytes.Equal(o.RouteEnd, p.ChildEnd) && (o.RouteEnd == nil) == (p.ChildEnd == nil)
}
