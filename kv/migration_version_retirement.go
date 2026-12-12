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

const historicalRetirementSelectorVersion byte = 1
const migrationRetirementSelectorVersion byte = 2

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
	if len(data) != 0 && data[0] == v4SourceSelectorVersion {
		return compileV4SourceSelector(data[1:])
	}
	request, err := decodeMigrationRetirementSelector(data)
	if err != nil {
		return store.VersionRetirementSelector{}, err
	}
	if store.MigrationRangeTouchesLegacyAlias(request.GetRangeStart(), request.GetRangeEnd()) && !retirementSelectorExcludesAlias(request) {
		if err := validateCleanupBracket(request); err != nil {
			return store.VersionRetirementSelector{}, err
		}
	}
	selector := store.VersionRetirementSelector{
		Match:     cleanupVersionFilter(request, migrationCleanupBracket(request).ContainsRoutedVersion),
		NoReclaim: request.GetKeyFamily() == distribution.MigrationFamilyLegacyListMetaDelta,
	}
	if data[0] == historicalRetirementSelectorVersion {
		return selector, nil
	}
	selector.AuthorizeCutover = func(view store.MigrationServingState, configuration uint64, record store.VersionRetirement) error {
		return authorizeRetirementSelector(request, view, configuration, record)
	}
	return selector, nil
}

// Historical user selectors can contain redundant exclusions. Their matcher
// still excludes aliases, and write authorization validates separately.
func retirementSelectorExcludesAlias(req *pb.CleanupMigrationRequest) bool {
	return req.GetKeyFamily() == distribution.MigrationFamilyUser && (req.GetExcludeKnownInternal() ||
		retirementPrefixExcluded([]byte(store.LegacyListMetaDeltaPrefix), req.GetRangeStart(), req.GetRangeEnd(), req.GetExcludePrefixes()))
}

func cleanupReadinessArmed(view store.MigrationServingState, start, end []byte) bool {
	for _, guard := range view.Readiness {
		if guard.Armed && routeRangeIntersects(start, end, guard.RouteStart, guard.RouteEnd) {
			return true
		}
	}
	return false
}

func authorizeRetirementSelector(request *pb.CleanupMigrationRequest, view store.MigrationServingState, configuration uint64, record store.VersionRetirement) error {
	if configuration != record.ConfigurationIndex {
		return errors.WithStack(store.ErrMigrationCleanupCutover)
	}
	start, end := cleanupRouteBounds(request)
	if cleanupReadinessArmed(view, start, end) {
		return errors.WithStack(store.ErrMigrationCleanupCutover)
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
	if len(data) == 0 || (data[0] != migrationRetirementSelectorVersion && data[0] != historicalRetirementSelectorVersion) {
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
	return encodeRetirementSelector(req, migrationRetirementSelectorVersion)
}

func encodeRetirementSelector(req *pb.CleanupMigrationRequest, version byte) ([]byte, error) {
	selector := &pb.CleanupMigrationRequest{
		RangeStart: bytes.Clone(req.GetRangeStart()), RangeEnd: bytes.Clone(req.GetRangeEnd()),
		KeyFamily: req.GetKeyFamily(), ExcludePrefixes: cloneMigrationByteSlices(req.GetExcludePrefixes()),
		ExcludeKnownInternal: req.GetExcludeKnownInternal(), RequiresRouteKeyCheck: req.GetRequiresRouteKeyCheck(),
		RequiresDecodedS3: req.GetRequiresDecodedS3(), RouteStart: bytes.Clone(req.GetRouteStart()), RouteEnd: bytes.Clone(req.GetRouteEnd()),
	}
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(selector)
	return append([]byte{version}, data...), errors.WithStack(err)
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

func privateMigrationRetirement(req *pb.CleanupMigrationRequest) bool {
	private := distribution.MigrationStagedDataScanPrefix()
	return bytes.HasPrefix(req.GetRangeStart(), private) && len(req.GetRangeEnd()) != 0 &&
		bytes.Compare(req.GetRangeEnd(), store.PrefixScanEnd(private)) <= 0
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
	return retirementGenerationFromProofs(view, proofs, groupID, req)
}

func retirementGenerationFromProofs(view store.MigrationServingState, proofs []migrationAdmissionProof, groupID uint64, req *pb.CleanupMigrationRequest) (string, error) {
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
		if !retirementProofMatchesCutover(proof, req) {
			return nil, errors.WithStack(store.ErrMigrationCleanupCutover)
		}
		identities = append(identities, proof.Generation+"/"+proof.identity)
	}
	return identities, nil
}

func retirementProofMatchesCutover(proof migrationAdmissionProof, req *pb.CleanupMigrationRequest) bool {
	return proof.JobID == req.GetJobId() &&
		proof.ConfigurationIndex == req.GetExpectedConfigurationIndex() &&
		proof.Role == store.MigrationNonOwner && req.GetMaxCommitTs() <= proof.MinWriteTSExclusive
}

// CheckMigrationCleanupAuthority checks the proposal against the group's
// durable state. Apply repeats authorization on the ordered entry.
func CheckMigrationCleanupAuthority(ctx context.Context, st store.MVCCStore, groupID uint64, req *pb.CleanupMigrationRequest) error {
	if privateMigrationRetirement(req) {
		return errors.WithStack(store.ErrMigrationCleanupCutover)
	}
	if err := checkCleanupNotRetired(ctx, st, req.GetJobId()); err != nil {
		return err
	}
	if _, err := migrationRetirementGeneration(ctx, st, groupID, req); err != nil {
		return err
	}
	// V3 also fences nonretired jobs with live ownership or partition state.
	return errors.WithStack(store.ErrMigrationCleanupCutover)
}

func checkCleanupNotRetired(ctx context.Context, st store.MVCCStore, jobID uint64) error {
	reader, ok := st.(store.MigrationRetirementReader)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	retired, err := reader.MigrationRetired(ctx, jobID)
	if err != nil {
		return errors.WithStack(err)
	}
	if retired {
		return errors.WithStack(store.ErrMigrationRetired)
	}
	return nil
}

func retirementPrefixExcluded(prefix, start, end []byte, exclusions [][]byte) bool {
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
