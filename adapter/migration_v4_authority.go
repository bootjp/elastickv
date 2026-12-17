package adapter

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"google.golang.org/protobuf/proto"
)

// migrationV4OpenProof is the required trusted input, never an RPC DTO.
// A future producer must pin the current job and exact fenced source child,
// verify the source ownership receipt, and attest both current group lineages,
// stable configurations and all-member confirmed holds (zero pending watermark).
// Cut must come from the same committed job binding after draining writes via
// BOTH alias interpretations. The v3 job alone cannot supply this witness.
// There is intentionally no live producer. This contract is for OpenJob only.
type migrationV4OpenProof struct {
	Job                    distribution.SplitJob
	Route                  distribution.RouteDescriptor
	Owner                  store.MigrationOwnershipState
	SourceHold, TargetHold store.MVCCHistoryHold
	Binding                *migrationV4FenceBinding
}

// The replicated v4 fence/hold receipt required from the job producer.
// Hold identities include each group's lineage and stable configuration.
type migrationV4FenceBinding struct {
	JobID, CatalogVersion, Cut            uint64
	Generation                            string
	RouteHash, SourceHoldID, TargetHoldID []byte
	ManifestDigest                        [sha256.Size]byte
	// Attests the route-scoped lock drain at this receipt's fenced cut.
	DrainedBracketID uint64
	// Attests from replicated write provenance that the fenced route has no
	// retained public writes under ChunkBlobPrefix. Local blob contents or
	// digest-shaped keys cannot establish this fact. No live producer exists.
	NoPublicChunkBlobHistory bool
}

type migrationV4Descriptor struct {
	header         *pb.MigrationV4JobHeader
	bracket        distribution.MigrationBracket
	catalogVersion uint64
	privatePrefix  []byte
	noReclaim      bool
	manifestDigest [sha256.Size]byte
}

var errV4Authority = errors.New("missing or inconsistent migration v4 open authority")

// validateMigrationV4Header compares a structurally decoded header with the
// scheduled bracket, independently of its claimed bracket ID. Authenticating
// the envelope and checking proof freshness are separate ingress obligations.
func validateMigrationV4Header(proof *migrationV4OpenProof, bracketID uint64, supplied *pb.MigrationV4JobHeader) (*migrationV4Descriptor, error) {
	expected, err := deriveMigrationV4Descriptor(proof, bracketID)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(expected.header, supplied) {
		return nil, errV4Authority
	}
	return expected, nil
}

func deriveMigrationV4Descriptor(p *migrationV4OpenProof, bracketID uint64) (*migrationV4Descriptor, error) {
	if p == nil || p.Binding == nil {
		return nil, errV4Authority
	}
	hash, err := p.validateBinding()
	if err != nil {
		return nil, err
	}
	bracket, err := p.plannedBracket(bracketID)
	if err != nil {
		return nil, err
	}
	return p.buildDescriptor(bracket, hash)
}

// buildDescriptor is shared by ledger ownership and the newer partition
// witness. Both callers verify ownership and the complete schedule first.
func (p *migrationV4OpenProof) buildDescriptor(bracket distribution.MigrationBracket, hash []byte) (*migrationV4Descriptor, error) {
	j, r, receipt := p.Job, p.Route, p.Binding
	h := &pb.MigrationV4JobHeader{
		JobId: j.JobID, BracketId: bracket.BracketID, SourceGroupId: j.SourceGroupID, TargetGroupId: j.TargetGroupID,
		SourceLineage: bytes.Clone(p.SourceHold.Source.Lineage[:]), TargetLineage: bytes.Clone(p.TargetHold.Source.Lineage[:]),
		SourceConfigurationIndex: p.SourceHold.ConfigurationIndex, TargetConfigurationIndex: p.TargetHold.ConfigurationIndex,
		OwnershipGeneration: receipt.Generation, RouteStart: bytes.Clone(r.Start), RouteEnd: bytes.Clone(r.End),
		PhysicalStart: bracket.Start, PhysicalEnd: bracket.End, SourceHoldId: bytes.Clone(receipt.SourceHoldID),
		TargetHoldId: bytes.Clone(receipt.TargetHoldID), HistoryFloor: p.SourceHold.Floor, FencedCut: p.Binding.Cut,
	}
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(h)
	if err != nil {
		return nil, fmt.Errorf("marshal v4 job header: %w", err)
	}
	d := &migrationV4Descriptor{
		header: h, bracket: bracket,
		catalogVersion: receipt.CatalogVersion,
		privatePrefix:  distribution.MigrationStagedDataKeyPrefix(j.JobID),
		noReclaim:      bracket.Family == distribution.MigrationFamilyLegacyListMetaDelta,
		manifestDigest: receipt.ManifestDigest,
	}
	h.DescriptorDigest = d.digest(wire, hash)
	return d, nil
}

func (p *migrationV4OpenProof) hasDrainedFence() bool {
	j := p.Job
	return j.JobID != 0 && j.SourceGroupID != 0 && j.TargetGroupID != 0 && j.TargetGroupID != j.SourceGroupID &&
		j.Phase == distribution.SplitJobPhaseDeltaCopy && j.PostFenceDrainCompleted && p.Binding.Cut != 0 && j.FenceTS == p.Binding.Cut
}

func (p *migrationV4OpenProof) matchesFencedRoute() bool {
	j, r := p.Job, p.Route
	return p.matchesChildRoute() && r.State == distribution.RouteStateWriteFenced && !r.StagedVisibilityActive && r.GroupID == j.SourceGroupID &&
		len(j.SplitKey) != 0 && bytes.Equal(r.Start, j.SplitKey) && (r.End == nil || len(r.End) != 0)
}

func (p *migrationV4OpenProof) matchesChildRoute() bool {
	j, r := p.Job, p.Route
	return j.SourceRouteID != 0 && r.RouteID != 0 && r.ParentRouteID == j.SourceRouteID &&
		(j.WorkingSourceRouteID == 0 || r.RouteID == j.WorkingSourceRouteID)
}

func (p *migrationV4OpenProof) matchesOwnerRoute() bool {
	r, o := p.Route, p.Owner
	return o.LocalGroupID == r.GroupID && o.OwnerGroupID == r.GroupID && o.RouteID == r.RouteID && o.ParentRouteID == r.ParentRouteID &&
		o.MinWriteTSExclusive == r.MinWriteTSExclusive && bytes.Equal(o.RouteStart, r.Start) && sameV4End(o.RouteEnd, r.End)
}

func (p *migrationV4OpenProof) matchesOwnerEvidence(hash []byte) bool {
	j, o := p.Job, p.Owner
	return bytes.Equal(o.DescriptorHash, hash) && o.Role == store.MigrationOwner && !o.Staged &&
		store.MigrationOwnershipEvidenceValid(o) && o.JobID == j.JobID && o.ConfigurationIndex == p.SourceHold.ConfigurationIndex &&
		j.FenceCatalogVersion != 0 && o.CatalogVersion == j.FenceCatalogVersion
}

// validateBinding cross-checks the committed receipt with the pinned records.
func (p *migrationV4OpenProof) validateBinding() ([]byte, error) {
	r := p.Route
	if !p.hasDrainedFence() || !p.matchesFencedRoute() || !p.coversChunkBlobHistory() {
		return nil, errV4Authority
	}
	hash, err := distribution.OwnershipPartitionDescriptorHash(r)
	if err != nil || !p.matchesOwnerEvidence(hash) || !p.matchesOwnerRoute() {
		return nil, errV4Authority
	}
	if !p.matchesHoldRanges() || !p.matchesFenceReceipt(hash) {
		return nil, errV4Authority
	}
	return hash, nil
}

func (p *migrationV4OpenProof) coversChunkBlobHistory() bool {
	prefix := []byte(s3keys.ChunkBlobPrefix)
	r := p.Route
	return bytes.Compare(r.Start, store.PrefixScanEnd(prefix)) >= 0 ||
		(len(r.End) != 0 && bytes.Compare(r.End, prefix) <= 0) || p.Binding.NoPublicChunkBlobHistory
}

func (p *migrationV4OpenProof) matchesHoldRanges() bool {
	// Export reads the fenced route. Promotion reads staged keys for this job.
	j, r := p.Job, p.Route
	staged := distribution.MigrationStagedDataKeyPrefix(j.JobID)
	return p.matchesHold(p.SourceHold, j.SourceGroupID, r.Start, r.End) &&
		p.matchesHold(p.TargetHold, j.TargetGroupID, staged, store.PrefixScanEnd(staged)) &&
		p.SourceHold.Floor == p.TargetHold.Floor
}

func (p *migrationV4OpenProof) matchesFenceReceipt(hash []byte) bool {
	receipt := p.Binding
	return receipt.JobID == p.Job.JobID && receipt.CatalogVersion == p.Owner.CatalogVersion && receipt.Generation == p.Owner.Generation &&
		bytes.Equal(receipt.RouteHash, hash) && bytes.Equal(receipt.SourceHoldID, migrationV4HoldID(p.SourceHold)) &&
		bytes.Equal(receipt.TargetHoldID, migrationV4HoldID(p.TargetHold))
}

func (p *migrationV4OpenProof) plannedBracket(bracketID uint64) (distribution.MigrationBracket, error) {
	r := p.Route
	manifest, err := distribution.PlanMigrationV4Manifest(r.Start, r.End)
	if err != nil {
		return distribution.MigrationBracket{}, fmt.Errorf("plan v4 migration brackets: %w", err)
	}
	if manifest.Digest() != p.Binding.ManifestDigest {
		return distribution.MigrationBracket{}, errV4Authority
	}
	brackets, err := p.scheduledExports(manifest.Entries())
	if err != nil {
		return distribution.MigrationBracket{}, err
	}
	for _, b := range brackets {
		if b.BracketID == bracketID {
			return b, nil
		}
	}
	return distribution.MigrationBracket{}, errV4Authority
}

func (p *migrationV4OpenProof) scheduledExports(entries []distribution.MigrationV4ManifestEntry) ([]distribution.MigrationBracket, error) {
	checkpoints := p.Job.BracketProgress
	index := 0
	var brackets []distribution.MigrationBracket
	var drained bool
	for _, entry := range entries {
		b := entry.MigrationBracket
		switch entry.Disposition {
		case distribution.MigrationV4DrainedLocks:
			if !p.validLockBracket(b, drained) {
				return nil, errV4Authority
			}
			drained = true
			continue
		case distribution.MigrationV4Export:
			brackets = append(brackets, b)
		case distribution.MigrationV4ResolverExcluded:
		default:
			return nil, errV4Authority
		}
		if !matchesV4CheckpointAt(checkpoints, index, b) {
			return nil, errV4Authority
		}
		index++
	}
	if index != len(checkpoints) || !drained {
		return nil, errV4Authority
	}
	return brackets, nil
}

func (p *migrationV4OpenProof) validLockBracket(b distribution.MigrationBracket, seen bool) bool {
	return !seen && b.BracketID != 0 && p.Binding.DrainedBracketID == b.BracketID && b.Family == distribution.MigrationFamilyTxnLock
}

func matchesV4CheckpointAt(checkpoints []distribution.SplitJobBracketProgress, index int, b distribution.MigrationBracket) bool {
	if index >= len(checkpoints) {
		return false
	}
	p := checkpoints[index]
	return p.BracketID == b.BracketID && p.Family == b.Family && p.ExportPhase == distribution.SplitJobExportPhaseDeltaCopy
}

func sameV4End(a, b []byte) bool { return (a == nil) == (b == nil) && bytes.Equal(a, b) }

func (p *migrationV4OpenProof) matchesHold(h store.MVCCHistoryHold, group uint64, start, end []byte) bool {
	return h.Source.JobID == p.Job.JobID && h.Source.SourceGroupID == group && h.Source.Generation != 0 &&
		h.Source.Lineage != [32]byte{} && h.ConfigurationIndex != 0 && h.PrepareIndex > h.ConfigurationIndex &&
		h.Floor != 0 && h.Floor <= p.Binding.Cut && bytes.Equal(h.Start, start) && sameV4End(h.End, end)
}

func migrationV4HoldID(h store.MVCCHistoryHold) []byte {
	data := []byte("migration/v4/hold\x00")
	for _, n := range []uint64{h.Source.SourceGroupID, h.Source.JobID, h.Source.Generation, h.Source.Index, h.ConfigurationIndex, h.PrepareIndex, h.Floor} {
		data = binary.BigEndian.AppendUint64(data, n)
	}
	data = append(data, h.Source.Lineage[:]...)
	data = appendV4Field(data, h.Start)
	sum := sha256.Sum256(appendV4Field(data, h.End))
	return sum[:]
}

func appendV4Field(dst, field []byte) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(field))), field...)
}

// The domain fixes the operation and the planner's family-shape, known-internal
// and value-aware route rules. Bind every explicit selector flag and exclusion.
// The header preimage has descriptor_digest absent to avoid a circular hash.
func (d migrationV4Descriptor) digest(header, routeHash []byte) []byte {
	b := d.bracket
	data := []byte("migration/v4/open-bracket/owned-event-cursor-v1\x00")
	for _, field := range [][]byte{header, routeHash, d.manifestDigest[:], d.privatePrefix, b.Start, b.End} {
		data = appendV4Field(data, field)
	}
	data = binary.BigEndian.AppendUint64(data, d.catalogVersion)
	data = binary.BigEndian.AppendUint64(data, b.BracketID)
	data = binary.BigEndian.AppendUint32(data, b.Family)
	for _, flag := range []bool{b.RequiresRouteKeyCheck, b.RequiresDecodedS3, b.ExcludeKnownInternal, b.DrainOnly, d.noReclaim} {
		if flag {
			data = append(data, 1)
		} else {
			data = append(data, 0)
		}
	}
	for _, prefix := range b.ExcludePrefixes {
		data = appendV4Field(data, prefix)
	}
	sum := sha256.Sum256(data)
	return sum[:]
}

// Read-only route predicate for an already derived bracket. The planner treats
// nil alias values as a union for scans; an ambiguous version proves neither route.
func (d migrationV4Descriptor) matchesVersion(key, value []byte) (bool, error) {
	b := d.bracket
	if d.header == nil || b.Family == 0 {
		return false, errV4Authority
	}
	if !b.ContainsRawKey(key) {
		return false, nil
	}
	if b.RequiresDecodedS3 {
		// Use the same catalog key as the transaction wrapper, including the
		// physical-key fallback for a publicly writable, undecodable suffix.
		return keyInRouteRange(kv.RouteOwnershipKey(key), d.header.RouteStart, d.header.RouteEnd), nil
	}
	if b.Family == distribution.MigrationFamilyLegacyListMetaDelta && value == nil {
		return false, errV4Authority
	}
	if kv.IsTxnInternalKey(key) {
		embedded := kv.ExtractTxnUserKey(key)
		if len(embedded) == 0 {
			return false, errV4Authority
		}
		if kv.IsPartitionedSQSKey(embedded) {
			return false, nil // Same resolver exclusion as the unwrapped row.
		}
		return b.ContainsRoutedKey(key, d.header.RouteStart, d.header.RouteEnd, kv.RouteOwnershipKey), nil
	}
	return b.ContainsRoutedVersion(key, value, d.header.RouteStart, d.header.RouteEnd, kv.RouteKey), nil
}

// storeProjection captures the validated participant descriptor, independent
// of the other participant's wire header. The store compares them at open.
func (d migrationV4Descriptor) storeProjection() *store.MigrationV4BracketProjection {
	h := proto.CloneOf(d.header)
	projection := &store.MigrationV4BracketProjection{Header: migrationwire.DomainJobHeader(h)}
	if d.bracket.Family != distribution.MigrationFamilyLegacyListMetaDelta {
		d.header = proto.CloneOf(h)
		d.bracket = d.bracket.Clone()
		projection.SelectKey = func(key []byte) (bool, error) { return d.matchesVersion(key, nil) }
	}
	return projection
}
