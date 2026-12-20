package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const casTimestampBytes = 8

// CASPredicateTS returns zero for absent, ambiguous or malformed predicates.
// A scoped predicate never populates the legacy wire field.
func CASPredicateTS(legacy uint64, token []byte) uint64 {
	if len(token) == 0 {
		return legacy
	}
	if legacy != 0 || len(token) != casTimestampBytes+sha256.Size {
		return 0
	}
	return binary.BigEndian.Uint64(token)
}

// ReplacementCASVersion advances only the version, never the ownership identity.
func ReplacementCASVersion(token []byte, ts uint64) []byte {
	if CASPredicateTS(0, token) == 0 {
		return nil
	}
	return append(binary.BigEndian.AppendUint64(nil, ts), token[casTimestampBytes:]...)
}

func casCandidateRoute(route distribution.Route, scoped bool) bool {
	if !scoped {
		return versionCASInitialRoute(route)
	}
	return route.State == distribution.RouteStateActive && !route.StagedVisibilityActive && route.MinWriteTSExclusive != 0
}

type scopedCASOwner struct {
	identity raftbootstrap.Identity
	version  uint64
	route    uint64
	floor    uint64
	scope    [sha256.Size]byte
}

func (o scopedCASOwner) token(ts uint64) []byte {
	return append(binary.BigEndian.AppendUint64(nil, ts), o.scope[:]...)
}

func scopedOwnerForKey(policy raftbootstrap.PolicyRecord, activation uint64, view store.MigrationServingState, key []byte) (scopedCASOwner, error) {
	end := nextScanCursor(key)
	for _, g := range view.Readiness {
		if g.Armed && routeRangeIntersects(key, end, g.RouteStart, g.RouteEnd) {
			return scopedCASOwner{}, errors.WithStack(ErrVersionCASUnavailable)
		}
	}
	proofs, err := migrationAdmissionRangeProofs(view, migrationApplyRange{key, end})
	if err != nil || len(proofs) != 1 {
		return scopedCASOwner{}, errors.Join(ErrVersionCASUnavailable, err)
	}
	p := proofs[0]
	if !promotedCASOwner(policy, activation, p) {
		return scopedCASOwner{}, errors.WithStack(ErrVersionCASUnavailable)
	}
	// The activation commits the group lineage. The job, unlike a refresh
	// index, changes when ownership returns to a previous group.
	h := sha256.New()
	h.Write([]byte("elastickv/cas/owner/v4\x00"))
	h.Write(policy.RouteActivation[:])
	h.Write(binary.BigEndian.AppendUint64(nil, p.LocalGroupID))
	h.Write(binary.BigEndian.AppendUint64(nil, p.JobID))
	h.Write(key)
	return scopedCASOwner{identity: policy.Identity, version: p.CatalogVersion, route: p.RouteID, floor: p.MinWriteTSExclusive, scope: [sha256.Size]byte(h.Sum(nil))}, nil
}

func promotedCASOwner(policy raftbootstrap.PolicyRecord, activation uint64, p migrationAdmissionProof) bool {
	return p.partition == nil && p.Role == store.MigrationOwner && !p.Staged && p.MinWriteTSExclusive != 0 &&
		p.LocalGroupID == policy.Identity.Group && p.OwnerGroupID == policy.Identity.Group &&
		p.ConfigurationIndex == policy.Configuration.Index && p.AppliedIndex > activation && p.JobID != 0 && p.RouteID != 0
}

func readScopedCASOwner(ctx context.Context, st store.MVCCStore, gid uint64, key []byte) (scopedCASOwner, error) {
	meta, ok := st.(routeActivationStore)
	if !ok || !versionCASDirectKey(key) {
		return scopedCASOwner{}, errors.WithStack(ErrVersionCASUnavailable)
	}
	policy, activation, err := store.ReadRoutePolicy(ctx, meta)
	if errors.Is(err, store.ErrKeyNotFound) {
		return scopedCASOwner{}, errors.WithStack(ErrVersionCASUnavailable)
	}
	if err != nil {
		return scopedCASOwner{}, errors.WithStack(err)
	}
	if policy.Identity.Group != gid {
		return scopedCASOwner{}, errors.WithStack(ErrVersionCASUnavailable)
	}
	view, err := readMigrationServingState(ctx, st)
	if err != nil {
		return scopedCASOwner{}, err
	}
	return scopedOwnerForKey(policy, activation, view, key)
}

func validateScopedCAS(ctx context.Context, st store.MVCCStore, gid uint64, mut *pb.Mutation) (scopedCASOwner, error) {
	owner, err := readScopedCASOwner(ctx, st, gid, mut.Key)
	if err != nil {
		return scopedCASOwner{}, err
	}
	ts := CASPredicateTS(mut.ExpectedCommitTs, mut.ExpectedScopedVersion)
	if ts == 0 || !bytes.Equal(mut.ExpectedScopedVersion, owner.token(ts)) {
		return scopedCASOwner{}, errors.WithStack(ErrVersionCASUnavailable)
	}
	return owner, nil
}

func (f *kvFSM) checkAppliedCASPredicate(ctx context.Context, req *pb.Request, mut *pb.Mutation) (uint64, error) {
	if len(mut.ExpectedScopedVersion) == 0 {
		return 0, f.checkAppliedVersionCASRoute(ctx, req.VersionCasGroupId, req.ObservedRouteVersion, mut.Key)
	}
	owner, err := validateScopedCAS(ctx, f.store, req.VersionCasGroupId, mut)
	if err != nil {
		return 0, err
	}
	if owner.identity != f.NativeGroupIdentity() || f.shardGroupID != req.VersionCasGroupId || owner.version != req.ObservedRouteVersion {
		return 0, errors.WithStack(ErrRouteWriteFenced)
	}
	return owner.floor, nil
}

func readScopedVersion(ctx context.Context, g *ShardGroup, route distribution.Route, key []byte, ts uint64) (store.VersionedValue, error) {
	before, err := readScopedCASOwner(ctx, g.Store, route.GroupID, key)
	if err != nil {
		return store.VersionedValue{}, err
	}
	if before.route != route.RouteID || before.floor != route.MinWriteTSExclusive {
		return store.VersionedValue{}, errors.WithStack(ErrVersionCASUnavailable)
	}
	if err := g.versionReadAdmission(ctx); err != nil {
		return store.VersionedValue{}, err
	}
	record, readErr := g.generationPoint(ctx, route, key, ts)
	if readErr != nil && !errors.Is(readErr, store.ErrKeyNotFound) {
		return store.VersionedValue{}, errors.WithStack(readErr)
	}
	after, err := readScopedCASOwner(ctx, g.Store, route.GroupID, key)
	if err != nil || before != after {
		return store.VersionedValue{}, errors.Join(ErrVersionCASUnavailable, err)
	}
	if readErr == nil {
		record.ScopedVersion = before.token(record.TS)
	}
	return record, errors.WithStack(readErr)
}
