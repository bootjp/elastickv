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

func compileMigrationRetirementSelector(data []byte) (func([]byte, []byte) bool, error) {
	request, err := decodeMigrationRetirementSelector(data)
	if err != nil {
		return nil, err
	}
	return migrationCleanupOptionsFromProto(request, 0).AcceptVersion, nil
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
	// Retired private staging belongs to an already closed job. It cannot be
	// returned by public reads or promoted after the durable job retirement.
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
	generation, err := f.migrationRetirementGeneration(ctx, req)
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

func (f *kvFSM) migrationRetirementGeneration(ctx context.Context, req *pb.CleanupMigrationRequest) (string, error) {
	view, err := readMigrationServingState(ctx, f.store)
	if err != nil {
		return "", err
	}
	start, end := req.GetRouteStart(), req.GetRouteEnd()
	if len(start) == 0 && len(end) == 0 {
		start, end = req.GetRangeStart(), req.GetRangeEnd()
	}
	proofs, err := migrationAdmissionRangeProofs(view, migrationApplyRange{start: start, end: end})
	if err != nil || len(proofs) == 0 {
		return "", errors.Wrap(errors.Join(store.ErrMigrationOwnership, err), "retirement requires replicated ownership lineage")
	}
	adopting, err := MigrationVersionAdoptionEnabled(ctx, f.store)
	if err != nil {
		return "", err
	}
	var jobID uint64
	if adopting {
		jobID = req.GetJobId()
	}
	identities, err := retirementProofIdentities(view, proofs, f.shardGroupID, jobID)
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

func retirementProofIdentities(view store.MigrationServingState, proofs []migrationAdmissionProof, groupID, jobID uint64) ([]string, error) {
	identities := make([]string, 0, len(proofs))
	for _, proof := range proofs {
		if proof.Generation == "" || proof.LocalGroupID != groupID || !retirementProofJobMatches(proof, jobID) || !proof.evidenceValid(view) {
			return nil, errors.WithStack(store.ErrMigrationOwnership)
		}
		identities = append(identities, proof.Generation+"/"+proof.identity)
	}
	return identities, nil
}

func retirementProofJobMatches(proof migrationAdmissionProof, jobID uint64) bool {
	return jobID == 0 || proof.JobID == jobID
}
