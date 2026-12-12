package kv

import (
	"bytes"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv/internal/cleanupv2"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Reserve a Raft-only field to distinguish new version-cleanup encodings
// from records written when field 22 was also the source group on the wire.
const currentCleanupWireMarker protowire.Number = 1000

func appendCurrentCleanupWireMarker(data []byte) []byte {
	return protowire.AppendVarint(protowire.AppendTag(data, currentCleanupWireMarker, protowire.VarintType), 1)
}

func hasHistoricalCleanupSourceGroup(data []byte) bool {
	var historical bool
	for len(data) != 0 {
		number, kind, size := protowire.ConsumeField(data)
		if size < 0 {
			return false
		}
		if number == currentCleanupWireMarker {
			return false
		}
		historical = historical || (number == 22 && kind == protowire.VarintType)
		data = data[size:]
	}
	return historical
}

func decodeHistoricalCleanup(data []byte) (*pb.CleanupMigrationRequest, error) {
	var old cleanupv2.CleanupMigrationRequest
	if err := proto.Unmarshal(data, &old); err != nil {
		return nil, errors.Join(store.ErrMigrationCleanupCutover, err)
	}
	if old.Mode != cleanupv2.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS ||
		old.JobId == 0 || old.KeyFamily == 0 || !validVersionTwoControls(&old) {
		return nil, errors.WithStack(store.ErrMigrationCleanupCutover)
	}
	req := &pb.CleanupMigrationRequest{
		JobId: old.JobId, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: old.RangeStart, RangeEnd: old.RangeEnd, Cursor: old.Cursor,
		MaxCommitTs: old.MaxCommitTs, MaxVersions: old.MaxVersions, MaxBytes: old.MaxBytes, MaxScannedBytes: old.MaxScannedBytes,
		KeyFamily: old.KeyFamily, RouteStart: old.RouteStart, RouteEnd: old.RouteEnd, ExcludeKnownInternal: old.ExcludeKnownInternal,
		ExcludePrefixes: old.ExcludePrefixes, RequiresRouteKeyCheck: old.RequiresRouteKeyCheck, RequiresDecodedS3: old.RequiresDecodedS3,
		RequireConfigurationIndex: old.RequireConfigurationIndex, ExpectedConfigurationIndex: old.ExpectedConfigurationIndex,
		ExpectedSourceGroupId: old.ExpectedSourceGroupId,
	}
	if !safeHistoricalCleanupRange(req) {
		return nil, errors.WithStack(store.ErrMigrationCleanupCutover)
	}
	proof, err := translateVersionTwoOwnership(old.Ownership)
	if err != nil {
		return nil, err
	}
	req.Ownership = proof
	return req, nil
}

func validVersionTwoControls(old *cleanupv2.CleanupMigrationRequest) bool {
	return len(old.ProtoReflect().GetUnknown()) == 0 &&
		len(old.PartitionTransition) == 0 && len(old.NamespaceAdmission) == 0
}

func translateVersionTwoOwnership(p *cleanupv2.MigrationOwnershipProof) (*pb.MigrationOwnershipProof, error) {
	if p == nil {
		return nil, nil
	}
	if len(p.ProtoReflect().GetUnknown()) != 0 {
		return nil, errors.WithStack(store.ErrMigrationCleanupCutover)
	}
	return &pb.MigrationOwnershipProof{
		Generation: p.Generation, LocalGroupId: p.LocalGroupId, OwnerGroupId: p.OwnerGroupId, CatalogVersion: p.CatalogVersion,
		MinWriteTsExclusive: p.MinWriteTsExclusive, RouteStart: p.RouteStart, RouteEnd: p.RouteEnd, RouteId: p.RouteId,
		ParentRouteId: p.ParentRouteId, Staged: p.Staged, Role: pb.MigrationOwnershipRole(p.Role), DescriptorHash: p.DescriptorHash,
		WriteFloorKnown: p.WriteFloorKnown, SourceTrackerVersion: p.SourceTrackerVersion, SourceAppliedIndex: p.SourceAppliedIndex,
	}, nil
}

// Alias and private staging intervals are quarantined even on an empty page.
// Internal families must stay within their route-filtered cleanup bracket.
// For user pages the matcher must exclude any other internal overlap.
func safeHistoricalCleanupRange(req *pb.CleanupMigrationRequest) bool {
	start, end := req.RangeStart, req.RangeEnd
	if len(end) != 0 && bytes.Compare(start, end) >= 0 ||
		store.MigrationRangeTouchesLegacyAlias(start, end) ||
		cleanupTouchesPrefix(start, end, distribution.MigrationStagedDataScanPrefix()) {
		return false
	}
	if req.KeyFamily != distribution.MigrationFamilyUser {
		return req.KeyFamily != distribution.MigrationFamilyLegacyListMetaDelta && validatePlannedCleanupBracket(req) == nil
	}
	return safeHistoricalUserCleanupRange(req)
}

func safeHistoricalUserCleanupRange(req *pb.CleanupMigrationRequest) bool {
	start, end := req.RangeStart, req.RangeEnd
	// A direct matcher ignores its route bounds, even when they select
	// the lineage used to name the retirement.
	routeStart, routeEnd := cleanupRouteBounds(req)
	if !req.RequiresRouteKeyCheck && !req.RequiresDecodedS3 && !withinCleanupBounds(start, end, routeStart, routeEnd) {
		return false
	}
	if !req.ExcludeKnownInternal {
		for _, prefix := range distribution.MigrationKnownInternalPrefixes() {
			if cleanupTouchesPrefix(start, end, prefix) && !versionTwoPrefixExcluded(prefix, start, end, req.ExcludePrefixes) {
				return false
			}
		}
	}
	return true
}

func versionTwoPrefixExcluded(prefix, start, end []byte, exclusions [][]byte) bool {
	if bytes.Compare(prefix, start) > 0 {
		start = prefix
	}
	if limit := store.PrefixScanEnd(prefix); len(end) == 0 || bytes.Compare(end, limit) > 0 {
		end = limit
	}
	for _, excluded := range exclusions {
		if bytes.HasPrefix(start, excluded) && withinCleanupBounds(start, end, excluded, store.PrefixScanEnd(excluded)) {
			return true
		}
	}
	return false
}
