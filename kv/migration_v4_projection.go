package kv

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"google.golang.org/protobuf/proto"
)

// V4TransferProjection derives the local selector for a decided transfer.
// The caller verifies the participant holds and lineages.
func V4TransferProjection(d store.V4PrepareDecision, h *pb.MigrationV4JobHeader) (*store.MigrationV4BracketProjection, error) {
	if !d.Valid() || h == nil || len(h.ProtoReflect().GetUnknown()) != 0 ||
		!v4ProjectionHeaderMatchesDecision(h, d) {
		return nil, store.ErrMigrationOwnership
	}
	manifest, err := distribution.PlanMigrationV4Manifest(d.ChildStart, d.ChildEnd)
	if err != nil || manifest.Digest() != d.Manifest {
		return nil, store.ErrMigrationOwnership
	}
	for _, entry := range manifest.Entries() {
		if entry.BracketID == h.BracketId {
			return v4ProjectionForEntry(d, h, entry)
		}
	}
	return nil, store.ErrMigrationOwnership
}

func v4ProjectionHeaderMatchesDecision(h *pb.MigrationV4JobHeader, d store.V4PrepareDecision) bool {
	return h.JobId == d.JobID && h.SourceGroupId == d.Source.Group && h.TargetGroupId == d.Target.Group &&
		h.FencedCut == d.Cut && h.OwnershipGeneration == d.OwnershipGeneration &&
		h.HistoryFloor != 0 && h.HistoryFloor <= d.Cut &&
		bytes.Equal(h.RouteStart, d.ChildStart) && sameV4ProjectionBound(h.RouteEnd, d.ChildEnd)
}

func v4ProjectionForEntry(d store.V4PrepareDecision, h *pb.MigrationV4JobHeader, entry distribution.MigrationV4ManifestEntry) (*store.MigrationV4BracketProjection, error) {
	b := entry.MigrationBracket
	if entry.Disposition != distribution.MigrationV4Export || !bytes.Equal(b.Start, h.PhysicalStart) || !sameV4ProjectionBound(b.End, h.PhysicalEnd) {
		return nil, store.ErrMigrationOwnership
	}
	local := proto.CloneOf(h)
	local.DescriptorDigest = nil
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(local)
	if err != nil {
		return nil, fmt.Errorf("marshal V4 projection header: %w", err)
	}
	alias := b.Family == distribution.MigrationFamilyLegacyListMetaDelta
	local.DescriptorDigest = V4BracketDigest(wire, d.ChildHash[:], d.Manifest, distribution.MigrationStagedDataKeyPrefix(d.JobID), d.CatalogVersion, b, alias)
	if !bytes.Equal(local.DescriptorDigest, h.DescriptorDigest) {
		return nil, store.ErrMigrationOwnership
	}
	projection := &store.MigrationV4BracketProjection{Header: migrationwire.DomainJobHeader(local)}
	if !alias {
		selector := &pb.MigrationV4JobHeader{RouteStart: bytes.Clone(d.ChildStart), RouteEnd: bytes.Clone(d.ChildEnd)}
		projection.SelectKey = func(key []byte) (bool, error) { return V4BracketMatchesVersion(selector, b, key, nil) }
	}
	return projection, nil
}

func sameV4ProjectionBound(a, b []byte) bool { return (a == nil) == (b == nil) && bytes.Equal(a, b) }

func appendV4Field(dst, field []byte) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(field))), field...)
}

// V4BracketDigest binds the descriptor to its planner inputs.
// The domain fixes the operation and the planner's family-shape, known-internal
// and value-aware route rules. Bind every explicit selector flag and exclusion.
// The header preimage has descriptor_digest absent to avoid a circular hash.
func V4BracketDigest(header, routeHash []byte, manifest [sha256.Size]byte, privatePrefix []byte, catalogVersion uint64, b distribution.MigrationBracket, noReclaim bool) []byte {
	data := []byte("migration/v4/open-bracket/owned-event-cursor-v1\x00")
	for _, field := range [][]byte{header, routeHash, manifest[:], privatePrefix, b.Start, b.End} {
		data = appendV4Field(data, field)
	}
	data = binary.BigEndian.AppendUint64(data, catalogVersion)
	data = binary.BigEndian.AppendUint64(data, b.BracketID)
	data = binary.BigEndian.AppendUint32(data, b.Family)
	for _, flag := range []bool{b.RequiresRouteKeyCheck, b.RequiresDecodedS3, b.ExcludeKnownInternal, b.DrainOnly, noReclaim} {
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

// V4BracketMatchesVersion is the read-only route predicate for an already derived bracket. The planner treats
// nil alias values as a union for scans; an ambiguous version proves neither route.
func V4BracketMatchesVersion(h *pb.MigrationV4JobHeader, b distribution.MigrationBracket, key, value []byte) (bool, error) {
	if h == nil || b.Family == 0 {
		return false, store.ErrMigrationOwnership
	}
	if !b.ContainsRawKey(key) {
		return false, nil
	}
	if b.RequiresDecodedS3 {
		// Use the same catalog key as the transaction wrapper, including the
		// physical-key fallback for a publicly writable, undecodable suffix.
		routed := RouteOwnershipKey(key)
		return bytes.Compare(routed, h.RouteStart) >= 0 && (len(h.RouteEnd) == 0 || bytes.Compare(routed, h.RouteEnd) < 0), nil
	}
	if b.Family == distribution.MigrationFamilyLegacyListMetaDelta && value == nil {
		return false, store.ErrMigrationOwnership
	}
	if IsTxnInternalKey(key) {
		return v4BracketMatchesTxnKey(h, b, key)
	}
	return b.ContainsRoutedVersion(key, value, h.RouteStart, h.RouteEnd, RouteKey), nil
}

func v4BracketMatchesTxnKey(h *pb.MigrationV4JobHeader, b distribution.MigrationBracket, key []byte) (bool, error) {
	embedded := ExtractTxnUserKey(key)
	if len(embedded) == 0 {
		return false, store.ErrMigrationOwnership
	}
	if IsPartitionedSQSKey(embedded) {
		return false, nil // Same resolver exclusion as the unwrapped row.
	}
	return b.ContainsRoutedKey(key, h.RouteStart, h.RouteEnd, RouteOwnershipKey), nil
}
