package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

const migrationRetirementSelectorVersion byte = 1

func (f *kvFSM) VersionRetirementReady() error {
	if f.versionRetirementLoadErr != nil {
		return f.versionRetirementLoadErr
	}
	if !f.versionRetirementConfigured {
		return errors.WithStack(store.ErrVersionRetirementUnavailable)
	}
	active, err := MigrationVersionAdoptionEnabled(context.Background(), f.store)
	if err != nil {
		return err
	}
	if active {
		retirement, ok := f.store.(store.VersionRetirementStore)
		if !ok {
			return errors.WithStack(store.ErrVersionRetirementUnavailable)
		}
		return errors.WithStack(retirement.VersionAdoptionReady(context.Background()))
	}
	return nil
}

func compileMigrationRetirementSelector(data []byte) (store.VersionRetirementSelector, error) {
	request, err := decodeMigrationRetirementSelector(data)
	if err != nil {
		return store.VersionRetirementSelector{}, err
	}
	if store.MigrationRangeTouchesLegacyAlias(request.GetRangeStart(), request.GetRangeEnd()) {
		if err := validateCleanupBracket(request); err != nil {
			return store.VersionRetirementSelector{}, err
		}
	}
	return store.VersionRetirementSelector{
		AuthorizeCutover: func(view store.MigrationServingState, configuration uint64, record store.VersionRetirement) error {
			return authorizeRetirementSelector(request, view, configuration, record)
		},
		Match:     migrationCleanupOptionsFromProto(request, 0).AcceptVersion,
		NoReclaim: request.GetKeyFamily() == distribution.MigrationFamilyLegacyListMetaDelta,
	}, nil
}

func authorizeRetirementSelector(request *pb.CleanupMigrationRequest, view store.MigrationServingState, configuration uint64, record store.VersionRetirement) error {
	if configuration != record.ConfigurationIndex {
		return errors.WithStack(store.ErrMigrationCleanupCutover)
	}
	start, end := cleanupRouteBounds(request)
	for _, guard := range view.Readiness {
		if guard.Armed && routeRangeIntersects(start, end, guard.RouteStart, guard.RouteEnd) {
			return errors.WithStack(store.ErrMigrationCleanupCutover)
		}
	}
	if !bytes.Equal(request.GetRangeStart(), record.StartKey) || !bytes.Equal(request.GetRangeEnd(), record.EndKey) {
		return errors.WithStack(store.ErrVersionRetirementConflict)
	}
	if err := checkCommittedCleanupSelector(request); err != nil {
		return err
	}
	bound := proto.CloneOf(request)
	bound.JobId, bound.ExpectedConfigurationIndex, bound.MaxCommitTs = record.JobID, record.ConfigurationIndex, record.CommitCeiling
	generation, err := retirementGenerationFromView(view, record.GroupID, bound)
	if err != nil {
		return err
	}
	if generation != record.Generation {
		return errors.WithStack(store.ErrVersionRetirementConflict)
	}
	return nil
}

func decodeMigrationRetirementSelector(data []byte) (*pb.CleanupMigrationRequest, error) {
	if len(data) == 0 || data[0] != migrationRetirementSelectorVersion {
		return nil, errors.WithStack(store.ErrVersionRetirementUnavailable)
	}
	request := &pb.CleanupMigrationRequest{}
	if err := proto.Unmarshal(data[1:], request); err != nil {
		return nil, errors.Wrap(err, "decode retirement selector")
	}
	if len(request.ProtoReflect().GetUnknown()) != 0 {
		return nil, errors.WithStack(store.ErrVersionRetirementUnavailable)
	}
	return request, nil
}

func encodeMigrationRetirementSelector(req *pb.CleanupMigrationRequest) ([]byte, error) {
	selector := &pb.CleanupMigrationRequest{
		RangeStart: bytes.Clone(req.GetRangeStart()), RangeEnd: bytes.Clone(req.GetRangeEnd()),
		KeyFamily: req.GetKeyFamily(), ExcludePrefixes: cloneMigrationByteSlices(req.GetExcludePrefixes()),
		ExcludeKnownInternal: req.GetExcludeKnownInternal(), RequiresRouteKeyCheck: req.GetRequiresRouteKeyCheck(),
		RequiresDecodedS3: req.GetRequiresDecodedS3(), RouteStart: bytes.Clone(req.GetRouteStart()), RouteEnd: bytes.Clone(req.GetRouteEnd()),
	}
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(selector)
	return append([]byte{migrationRetirementSelectorVersion}, data...), errors.WithStack(err)
}

func (f *kvFSM) configureVersionRetirement() error {
	retirement, ok := f.store.(store.VersionRetirementStore)
	if !ok {
		return nil
	}
	if err := retirement.ConfigureVersionRetirement(compileMigrationRetirementSelector); err != nil {
		return errors.WithStack(err)
	}
	f.versionRetirementConfigured = true
	return nil
}

func (f *kvFSM) prepareMigrationVersionRetirement(ctx context.Context, req *pb.CleanupMigrationRequest) (store.VersionRetirementStore, *store.VersionRetirement, error) {
	// Private pages never create public logical retirement records. The store
	// rejects their removal under v3, including after a NONOWNER clear.
	if privateMigrationRetirement(req) {
		return nil, nil, nil
	}
	if req.GetMaxCommitTs() == 0 || !req.GetRequireConfigurationIndex() || f.shardGroupID == 0 {
		return nil, nil, errors.WithStack(store.ErrVersionRetirementUnavailable)
	}
	if err := f.validateRetirementSourceGroup(ctx, req); err != nil {
		return nil, nil, err
	}
	if err := f.verifyRetirementSourceSessions(ctx, req); err != nil {
		return nil, nil, err
	}
	retirement, ok := f.store.(store.VersionRetirementStore)
	if !ok {
		return nil, nil, errors.WithStack(store.ErrNotSupported)
	}
	generation, err := migrationRetirementGeneration(ctx, f.store, f.shardGroupID, req)
	if err != nil {
		return nil, nil, err
	}
	selector, err := encodeMigrationRetirementSelector(req)
	if err != nil {
		return nil, nil, err
	}
	return retirement, &store.VersionRetirement{
		ID:    fmt.Sprintf("job/%d/family/%d/config/%d/%s", req.GetJobId(), req.GetKeyFamily(), req.GetExpectedConfigurationIndex(), generation),
		JobID: req.GetJobId(), GroupID: f.shardGroupID, ConfigurationIndex: req.GetExpectedConfigurationIndex(), Generation: generation,
		CommitCeiling: req.GetMaxCommitTs(), StartKey: bytes.Clone(req.GetRangeStart()), EndKey: bytes.Clone(req.GetRangeEnd()), Selector: selector,
		NoReclaim: req.GetKeyFamily() == distribution.MigrationFamilyLegacyListMetaDelta,
	}, nil
}

func (f *kvFSM) validateRetirementSourceGroup(ctx context.Context, req *pb.CleanupMigrationRequest) error {
	adopting, err := MigrationVersionAdoptionEnabled(ctx, f.store)
	if err != nil {
		return err
	}
	if adopting && req.GetExpectedSourceGroupId() != f.shardGroupID {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	return nil
}

func privateMigrationRetirement(req *pb.CleanupMigrationRequest) bool {
	private := distribution.MigrationStagedDataScanPrefix()
	return bytes.HasPrefix(req.GetRangeStart(), private) && len(req.GetRangeEnd()) != 0 &&
		bytes.Compare(req.GetRangeEnd(), store.PrefixScanEnd(private)) <= 0
}

func (f *kvFSM) verifyRetirementSourceSessions(ctx context.Context, req *pb.CleanupMigrationRequest) error {
	guard, err := f.onlineMaintenanceGuard(ctx, req)
	if err != nil || guard == nil {
		return err
	}
	start, end := req.GetRouteStart(), req.GetRouteEnd()
	if len(start) == 0 && len(end) == 0 {
		start, end = readinessRouteRangeForScan(req.GetRangeStart(), req.GetRangeEnd())
	}
	for _, session := range guard.Sessions {
		if routeRangeIntersects(start, end, session.RouteStart, session.RouteEnd) {
			// Protect the entire logical interval, not just locally retained
			// rows on this page. Only the sealed, fenced post-cutover proof
			// accepted by onlineMaintenanceGuard can exempt a live session.
			return errors.WithStack(store.ErrVersionRetirementUnavailable)
		}
	}
	return nil
}

func cleanupRouteBounds(req *pb.CleanupMigrationRequest) ([]byte, []byte) {
	if len(req.GetRouteStart()) == 0 && len(req.GetRouteEnd()) == 0 {
		return req.GetRangeStart(), req.GetRangeEnd()
	}
	return req.GetRouteStart(), req.GetRouteEnd()
}

func migrationRetirementGeneration(ctx context.Context, st store.MVCCStore, groupID uint64, req *pb.CleanupMigrationRequest) (string, error) {
	view, err := readMigrationServingState(ctx, st)
	if err != nil {
		return "", err
	}
	return retirementGenerationFromView(view, groupID, req)
}

func retirementGenerationFromView(view store.MigrationServingState, groupID uint64, req *pb.CleanupMigrationRequest) (string, error) {
	start, end := cleanupRouteBounds(req)
	proofs, err := migrationAdmissionRangeProofs(view, migrationApplyRange{start: start, end: end})
	if err != nil || len(proofs) == 0 {
		return "", errors.Wrap(errors.Join(store.ErrMigrationOwnership, err), "retirement requires replicated ownership lineage")
	}
	identities, err := retirementProofIdentities(view, proofs, groupID, req)
	if err != nil {
		return "", err
	}
	slices.Sort(identities)
	identities = slices.Compact(identities)
	hash := sha256.New()
	for _, identity := range identities {
		_, _ = fmt.Fprintf(hash, "%d:%s", len(identity), identity)
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func retirementProofIdentities(view store.MigrationServingState, proofs []migrationAdmissionProof, groupID uint64, req *pb.CleanupMigrationRequest) ([]string, error) {
	identities := make([]string, 0, len(proofs))
	for _, proof := range proofs {
		if proof.Generation == "" || proof.LocalGroupID != groupID || !proof.evidenceValid(view) {
			return nil, errors.WithStack(store.ErrMigrationOwnership)
		}
		if proof.JobID != req.GetJobId() || proof.ConfigurationIndex != req.GetExpectedConfigurationIndex() || proof.Role != store.MigrationNonOwner || req.GetMaxCommitTs() > proof.MinWriteTSExclusive {
			return nil, errors.WithStack(store.ErrMigrationCleanupCutover)
		}
		identities = append(identities, proof.Generation+"/"+proof.identity)
	}
	return identities, nil
}

// CheckMigrationCleanupAuthority checks the proposal against the group's
// durable state. Apply repeats authorization on the ordered entry.
func CheckMigrationCleanupAuthority(ctx context.Context, st store.MVCCStore, groupID uint64, req *pb.CleanupMigrationRequest) error {
	if privateMigrationRetirement(req) {
		return errors.WithStack(store.ErrMigrationCleanupCutover)
	}
	reader, ok := st.(store.MigrationRetirementReader)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	retired, err := reader.MigrationRetired(ctx, req.GetJobId())
	if err != nil {
		return errors.WithStack(err)
	}
	if retired {
		return errors.WithStack(store.ErrMigrationRetired)
	}
	if _, err := migrationRetirementGeneration(ctx, st, groupID, req); err != nil {
		return err
	}
	// V3 also fences nonretired jobs with live ownership or partition state.
	return errors.WithStack(store.ErrMigrationCleanupCutover)
}
