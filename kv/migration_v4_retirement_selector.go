package kv

import (
	"bytes"
	"crypto/sha256"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// The selector pins the manifest digest followed by the canonical transfer
// header. Rebuild its bracket and verify the digest on recovery.
const v4SourceSelectorVersion byte = 3

func compileV4SourceSelector(raw []byte) (store.VersionRetirementSelector, error) {
	if len(raw) <= sha256.Size {
		return store.VersionRetirementSelector{}, errors.WithStack(store.ErrMigrationCleanupCutover)
	}
	pinned, raw := raw[:sha256.Size], raw[sha256.Size:]
	var h pb.MigrationV4JobHeader
	if err := pb.UnmarshalMigrationV4(raw, &h); err != nil {
		return store.VersionRetirementSelector{}, errors.WithStack(err)
	}
	manifest, err := distribution.PlanMigrationV4Manifest(h.RouteStart, h.RouteEnd)
	if err != nil {
		return store.VersionRetirementSelector{}, errors.WithStack(err)
	}
	digest := manifest.Digest()
	if !bytes.Equal(pinned, digest[:]) {
		return store.VersionRetirementSelector{}, errors.WithStack(store.ErrMigrationCleanupCutover)
	}
	for _, entry := range manifest.Entries() {
		b := entry.MigrationBracket
		if entry.Disposition == distribution.MigrationV4Export && b.BracketID == h.BracketId &&
			bytes.Equal(b.Start, h.PhysicalStart) && bytes.Equal(b.End, h.PhysicalEnd) {
			return v4SourceSelector(&h, b, sha256.Sum256(raw), digest), nil
		}
	}
	return store.VersionRetirementSelector{}, errors.WithStack(store.ErrMigrationCleanupCutover)
}

func v4SourceSelector(h *pb.MigrationV4JobHeader, b distribution.MigrationBracket, header, manifest [sha256.Size]byte) store.VersionRetirementSelector {
	return store.VersionRetirementSelector{
		NoReclaim: b.Family == distribution.MigrationFamilyLegacyListMetaDelta,
		Match:     func(key, value []byte) bool { return matchesV4SourceVersion(h, b, key, value) },
		CheckV4Record: func(record store.VersionRetirement) bool {
			var ref pb.MigrationV4RetireSourceBracketRequest
			return pb.UnmarshalMigrationV4(record.V4Request, &ref) == nil && v4SourceHeaderMatches(h, &ref, header, manifest) &&
				v4SourceRecordMatches(h, record)
		},
		AuthorizeV4Source: func(view store.MigrationServingState, config uint64, record store.VersionRetirement) error {
			return checkV4SourceCutover(h, view, config, record)
		},
	}
}

func matchesV4SourceVersion(h *pb.MigrationV4JobHeader, b distribution.MigrationBracket, key, value []byte) bool {
	if !b.ContainsRawKey(key) || IsPartitionedSQSKey(key) {
		return false
	}
	if b.RequiresDecodedS3 {
		return keyInMigrationRouteRange(RouteOwnershipKey(key), h.RouteStart, h.RouteEnd)
	}
	if IsTxnInternalKey(key) {
		embedded := ExtractTxnUserKey(key)
		return len(embedded) > 0 && !IsPartitionedSQSKey(embedded) && b.ContainsRoutedKey(key, h.RouteStart, h.RouteEnd, RouteOwnershipKey)
	}
	// The planner uses nil for a key-only scan across both alias routes. A
	// stored zero-byte payload has the base route even when a backend returns
	// nil. A deletion at this slot remains an absence at its original timestamp
	// whether exported as a retained tombstone or a retired anchor.
	if b.Family == distribution.MigrationFamilyLegacyListMetaDelta && value == nil {
		value = []byte{}
	}
	return b.ContainsRoutedVersion(key, value, h.RouteStart, h.RouteEnd, RouteKey)
}

func checkV4SourceCutover(h *pb.MigrationV4JobHeader, view store.MigrationServingState, config uint64, record store.VersionRetirement) error {
	if config != h.SourceConfigurationIndex || cleanupReadinessArmed(view, h.RouteStart, h.RouteEnd) {
		return errors.WithStack(store.ErrMigrationCleanupCutover)
	}
	proofs, err := migrationAdmissionRangeProofs(view, migrationApplyRange{start: h.RouteStart, end: h.RouteEnd})
	if err != nil || len(proofs) == 0 {
		return errors.Join(store.ErrMigrationCleanupCutover, err)
	}
	for _, proof := range proofs {
		if proof.OwnerGroupID != h.TargetGroupId {
			return errors.WithStack(store.ErrMigrationCleanupCutover)
		}
	}
	generation, err := retirementGenerationFromProofs(view, proofs, record.GroupID, &pb.CleanupMigrationRequest{
		JobId: record.JobID, ExpectedConfigurationIndex: config, MaxCommitTs: h.FencedCut,
	})
	if err != nil {
		return err
	}
	if generation != record.Generation {
		return errors.WithStack(store.ErrMigrationCleanupCutover)
	}
	return nil
}

func v4SourceHeaderMatches(h *pb.MigrationV4JobHeader, ref *pb.MigrationV4RetireSourceBracketRequest, header, manifest [sha256.Size]byte) bool {
	return bytes.Equal(ref.HeaderDigest, header[:]) && bytes.Equal(ref.ManifestDigest, manifest[:]) &&
		bytes.Equal(ref.SourceLineage, h.SourceLineage) && ref.SourceGroupId == h.SourceGroupId &&
		ref.JobId == h.JobId && ref.BracketId == h.BracketId
}

func v4SourceRecordMatches(h *pb.MigrationV4JobHeader, record store.VersionRetirement) bool {
	return record.ConfigurationIndex == h.SourceConfigurationIndex &&
		record.CommitCeiling == h.FencedCut && bytes.Equal(record.StartKey, h.PhysicalStart) &&
		bytes.Equal(record.EndKey, h.PhysicalEnd)
}
