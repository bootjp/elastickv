package kv

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// An invalid protobuf wire type keeps the command disjoint from legacy data
// requests. The command is available only to an installed authorizer.
const raftEncodeMVCCActivation byte = 0x5f

var ErrMVCCActivationUnauthorized = errors.New("MVCC activation requires an authorized lineage, configuration and drained history jobs")

type MVCCActivationCommand struct {
	Group         uint64
	Lineage       [16]byte
	Configuration raftengine.NativeConfiguration
	Authorization []byte
}

// MVCCActivationAuthorizer verifies replicated, deterministic evidence from
// the all-member capability and history-drain protocol. It must not consult
// the clock or exchange RPCs on the apply path.
type MVCCActivationAuthorizer func(context.Context, MVCCActivationCommand) error

func WithMVCCActivationAuthorizer(authorize MVCCActivationAuthorizer) FSMOption {
	return func(f *kvFSM) { f.mvccActivationAuthorizer = authorize }
}

func WithAuthenticatedMVCCActivationReplay(authorize func(index, term uint64, payload []byte) bool) FSMOption {
	return func(f *kvFSM) {
		f.mvccActivationAuthorizer = func(_ context.Context, command MVCCActivationCommand) error {
			payload, err := MarshalMVCCActivationCommand(command)
			if err != nil {
				return err
			}
			entry := f.pendingApplyIdentity
			if !authorize(entry.Index, entry.Term, payload) {
				return errors.WithStack(ErrMVCCActivationUnauthorized)
			}
			return nil
		}
	}
}

func (f *kvFSM) MVCCActivationConfigured() bool { return f.mvccActivationAuthorizer != nil }

func MarshalMVCCActivationCommand(command MVCCActivationCommand) ([]byte, error) {
	body, err := json.Marshal(command)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(body) >= maxMarshaledCommandSize {
		return nil, errors.New("MVCC activation command is too large")
	}
	return append([]byte{raftEncodeMVCCActivation}, body...), nil
}

// DecodeMVCCActivationCommand recognizes and validates the complete canonical
// frame. The caller still verifies the target scope and member approvals.
func DecodeMVCCActivationCommand(data []byte) (MVCCActivationCommand, bool, error) {
	var command MVCCActivationCommand
	if len(data) == 0 || data[0] != raftEncodeMVCCActivation {
		return command, false, nil
	}
	if err := json.Unmarshal(data[1:], &command); err != nil {
		return command, true, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	canonical, err := MarshalMVCCActivationCommand(command)
	if err != nil {
		return command, true, err
	}
	if !bytes.Equal(canonical, data) || command.Lineage == [16]byte{} || len(command.Authorization) == 0 {
		return command, true, errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	return command, true, nil
}

func (f *kvFSM) applyMVCCActivation(ctx context.Context, data []byte) any {
	if f.mvccActivationAuthorizer == nil {
		return errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	command, err := f.validateMVCCActivationCommand(data)
	if err != nil {
		return err
	}
	if err := f.mvccActivationAuthorizer(ctx, command); err != nil {
		return errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	return f.persistMVCCActivation(ctx, command)
}

func (f *kvFSM) persistMVCCActivation(ctx context.Context, command MVCCActivationCommand) any {
	applier, ok := f.store.(store.RaftEntryApplier)
	metadata, hasMetadata := f.store.(store.MVCCActivationStore)
	if !ok || !hasMetadata {
		return haltErr(errors.WithStack(store.ErrNotSupported))
	}
	prior, exists, err := metadata.ReadMVCCActivation(ctx)
	if err != nil {
		return haltErr(err)
	}
	if exists {
		if prior.Group == command.Group && prior.Lineage == command.Lineage && prior.ConfigurationIndex == command.Configuration.Index {
			return prior
		}
		return errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	entry := f.pendingApplyIdentity
	activation := store.MVCCActivation{
		Group: command.Group, Index: entry.Index, Term: entry.Term, ConfigurationIndex: command.Configuration.Index,
		Lineage: command.Lineage, EntryDigest: entry.Digest,
	}
	if err := applier.ApplyRaftEntry(ctx, entry.Index, func(ctx context.Context) error {
		return metadata.StageMVCCActivation(ctx, activation)
	}); err != nil {
		if errors.Is(err, store.ErrMVCCHistoryNotDrained) {
			return errors.WithStack(err)
		}
		return haltErr(errors.Wrap(err, "persist MVCC activation with applied position"))
	}
	return activation
}

func (f *kvFSM) validateMVCCActivationCommand(data []byte) (MVCCActivationCommand, error) {
	command, matched, err := DecodeMVCCActivationCommand(data)
	if err != nil || !matched || command.Group != f.shardGroupID {
		return command, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	actual := f.pendingNativeConfiguration
	if actual == nil || !MVCCActivationConfigurationMatches(command.Configuration, *actual) {
		return command, errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	entry := f.pendingApplyIdentity
	if !matchesMVCCActivationEntry(entry, actual.Index, f.pendingApplyIdx, data) {
		return command, errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	return command, nil
}

func matchesMVCCActivationEntry(entry raftengine.AppliedEntryIdentity, previous, applying uint64, data []byte) bool {
	return entry.Index > previous && entry.Index == applying && entry.Term != 0 &&
		entry == raftengine.NewAppliedEntryIdentity(entry.Index, entry.Term, 0, data)
}

func MVCCActivationConfigurationMatches(want, got raftengine.NativeConfiguration) bool {
	return want.Index != 0 && want.Index == got.Index && len(want.Voters) != 0 && want.AutoLeave == got.AutoLeave &&
		sameCapabilityIDs(want.Voters, got.Voters) && sameCapabilityIDs(want.VotersOutgoing, got.VotersOutgoing) &&
		sameCapabilityIDs(want.Learners, got.Learners) && sameCapabilityIDs(want.LearnersNext, got.LearnersNext) &&
		// A replica's listening address is local transport state. Only member
		// IDs and Raft roles are part of the deterministic apply decision.
		slices.EqualFunc(want.Members, got.Members, func(a, b raftengine.NativeConfigurationMember) bool { return a.ID == b.ID })
}

// MVCCLearnerActivation returns the durable activation identity needed for
// provisioning an enrolled learner's waiting WAL.
func (f *kvFSM) MVCCLearnerActivation(ctx context.Context) (raftengine.AppliedEntryIdentity, error) {
	st, ok := f.store.(store.MVCCActivationStore)
	if !ok {
		return raftengine.AppliedEntryIdentity{}, errors.WithStack(store.ErrNotSupported)
	}
	a, found, err := st.ReadMVCCActivation(ctx)
	if err != nil || !found {
		return raftengine.AppliedEntryIdentity{}, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	return raftengine.AppliedEntryIdentity{Index: a.Index, Term: a.Term, Digest: a.EntryDigest}, nil
}

// RouteScopedMigrationActivation binds the complete v4 rule to a single
// activation attempt and to the earlier logical MVCC activation on this group.
type RouteScopedMigrationActivation struct {
	Group             uint64
	Lineage           [16]byte
	Configuration     raftengine.NativeConfiguration
	Attempt           [32]byte
	DrainFence        [32]byte
	LogicalActivation store.MVCCActivation
	Manifest          [32]byte
	Authorization     []byte
}

type RouteActivationAuthorizer func(RouteScopedMigrationActivation, raftengine.NativeConfiguration, [32]byte, store.MVCCActivation) error

func WithRouteActivationAuthorizer(authorize RouteActivationAuthorizer) FSMOption {
	return func(f *kvFSM) { f.routeActivationAuthorizer = authorize }
}

type routeActivationStore interface {
	store.RaftControlMetadataStore
	store.MVCCActivationStore
	store.RouteActivationStore
	durableBootstrapIndex
}

var errRouteActivationDisabled = errors.New("route-scoped migration activation unavailable")

func (f *kvFSM) applyRouteScopedMigrationActivation(ctx context.Context, data []byte) any {
	applier, ok := f.store.(store.RaftEntryApplier)
	if !ok || f.pendingApplyIdx == 0 {
		return haltErr(errors.Mark(errors.WithStack(ErrMVCCActivationUnauthorized), ErrRaftEntryApply))
	}
	var rejected bool
	err := applier.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(tx context.Context) error {
		cmd, err := DecodeRouteScopedMigrationActivation(data)
		if err != nil {
			return err
		}
		rejected, err = f.rejectStaleScopedActivation(tx, data, cmd)
		if err != nil || rejected {
			return err
		}
		return f.stageRouteActivation(tx, data, cmd)
	})
	if err != nil {
		return haltErr(errors.Mark(err, ErrRaftEntryApply))
	}
	if rejected {
		return errors.WithStack(ErrMigrationActivationCutChanged)
	}
	return nil
}

func (f *kvFSM) rejectStaleScopedActivation(ctx context.Context, data []byte, cmd RouteScopedMigrationActivation) (bool, error) {
	st, ok := f.store.(migrationDrainPublicationStore)
	if !ok || f.routeActivationAuthorizer == nil || !f.matchesRouteActivationEntryIdentity(cmd, data) {
		return false, nil
	}
	actual := f.pendingNativeConfiguration
	record, err := store.ReadRouteActivationRecord(ctx, st)
	if err == nil {
		return f.rejectConflictingScopedActivation(ctx, record, cmd)
	}
	if !errors.Is(err, store.ErrKeyNotFound) {
		return false, errors.WithStack(err)
	}
	stale, err := routeActivationDrainStale(ctx, st, cmd)
	if err != nil {
		return false, err
	}
	if !stale && MVCCActivationConfigurationMatches(cmd.Configuration, *actual) {
		return false, nil
	}
	return f.rejectSignedScopedActivation(ctx, cmd)
}

func (f *kvFSM) rejectConflictingScopedActivation(ctx context.Context, record store.RouteActivationRecord, cmd RouteScopedMigrationActivation) (bool, error) {
	if record.Entry.EntryDigest == f.pendingApplyIdentity.Digest {
		return false, nil // Exact replay is checked against the recorded entry.
	}
	if f.pendingApplyIdx <= record.Entry.Index {
		return false, errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	return f.rejectSignedScopedActivation(ctx, cmd)
}

func (f *kvFSM) rejectSignedScopedActivation(ctx context.Context, cmd RouteScopedMigrationActivation) (bool, error) {
	if err := f.routeActivationAuthorizer(cmd, cmd.Configuration, cmd.Attempt, cmd.LogicalActivation); err != nil {
		return false, err
	}
	_, err := store.StageRaftEntryProgress(ctx, f.pendingApplyIdx)
	return true, errors.WithStack(err)
}

func routeActivationDrainStale(ctx context.Context, st migrationDrainPublicationStore, cmd RouteScopedMigrationActivation) (bool, error) {
	inventory, err := st.ReadMigrationDrainInventory(ctx)
	if errors.Is(err, store.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	applied, known, err := st.LastAppliedIndex()
	if err != nil || !known {
		return false, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	attempt, err := inventory.ActivationAttempt()
	if err != nil {
		return false, errors.WithStack(err)
	}
	// A later inventory or intervening entry invalidates the older cut.
	// Apply verifies the signed request before returning a stale verdict.
	return attempt != cmd.Attempt || inventory.Index < applied, nil
}

func (f *kvFSM) stageRouteActivation(ctx context.Context, data []byte, cmd RouteScopedMigrationActivation) error {
	actual := f.pendingNativeConfiguration
	if !f.matchesRouteActivationEntry(cmd, data) {
		return errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	st, ok := f.store.(routeActivationStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	if handled, err := f.replayRouteActivation(ctx, st); err != nil || handled {
		return err
	}
	if f.routeActivationAuthorizer == nil {
		return errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	logical, err := f.routeActivationCut(ctx, st, *actual)
	if err != nil {
		return err
	}
	if cmd.LogicalActivation != logical {
		return errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	entry := f.pendingApplyIdentity
	record := store.RouteActivationRecord{
		Entry: store.MVCCActivation{Group: cmd.Group, Lineage: cmd.Lineage, ConfigurationIndex: actual.Index,
			Index: entry.Index, Term: entry.Term, EntryDigest: entry.Digest},
		Logical: logical, Attempt: cmd.Attempt,
	}
	return errors.WithStack(st.StageRouteActivation(ctx, record, cmd.DrainFence, func(attempt [32]byte) error {
		return f.verifyRouteActivationApproval(cmd, *actual, attempt, logical)
	}))
}

func (f *kvFSM) verifyRouteActivationApproval(cmd RouteScopedMigrationActivation, actual raftengine.NativeConfiguration, attempt [32]byte, logical store.MVCCActivation) error {
	if attempt != cmd.Attempt {
		return errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	if err := f.routeActivationAuthorizer(cmd, actual, attempt, logical); err != nil {
		return err
	}
	if !f.commitTSFenceEnabled.Load() {
		return errRouteActivationDisabled
	}
	return nil
}

func (f *kvFSM) replayRouteActivation(ctx context.Context, st routeActivationStore) (bool, error) {
	record, err := store.ReadRouteActivationRecord(ctx, st)
	if errors.Is(err, store.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil || !routeActivationReplayMatches(f.pendingApplyIdentity, record.Entry) {
		return true, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	applied, known, err := st.LastAppliedIndex()
	if err != nil || !known || applied < record.Entry.Index {
		return true, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	policy, err := readAppliedBootstrapPolicy(ctx, st, f.NativeGroupIdentity(), applied)
	if err != nil || policy.Version != raftbootstrap.PolicyRouteVersion {
		return true, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	_, err = store.StageRaftEntryProgress(ctx, f.pendingApplyIdx)
	return true, errors.WithStack(err)
}

func routeActivationReplayMatches(entry raftengine.AppliedEntryIdentity, original store.MVCCActivation) bool {
	if entry.Digest != original.EntryDigest || entry.Index < original.Index {
		return false
	}
	if entry.Index == original.Index {
		return entry.Term == original.Term
	}
	return entry.Term >= original.Term
}

func (f *kvFSM) matchesRouteActivationEntry(cmd RouteScopedMigrationActivation, data []byte) bool {
	return f.matchesRouteActivationEntryIdentity(cmd, data) &&
		MVCCActivationConfigurationMatches(cmd.Configuration, *f.pendingNativeConfiguration)
}

func (f *kvFSM) matchesRouteActivationEntryIdentity(cmd RouteScopedMigrationActivation, data []byte) bool {
	actual := f.pendingNativeConfiguration
	return actual != nil && cmd.Group == f.raftBootstrapIdentity.Group && cmd.Lineage == f.raftBootstrapIdentity.Cluster &&
		matchesMVCCActivationEntry(f.pendingApplyIdentity, actual.Index, f.pendingApplyIdx, data)
}

func (f *kvFSM) routeActivationCut(ctx context.Context, st routeActivationStore, actual raftengine.NativeConfiguration) (store.MVCCActivation, error) {
	applied, known, err := st.LastAppliedIndex()
	if err != nil || !known || applied >= f.pendingApplyIdx {
		return store.MVCCActivation{}, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	policy, err := readAppliedBootstrapPolicy(ctx, st, f.raftBootstrapIdentity, applied)
	if err != nil || policy.Reservation != nil {
		return store.MVCCActivation{}, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	if err := VerifyAppliedBootstrapConfiguration(actual, policy.Configuration); err != nil {
		return store.MVCCActivation{}, err
	}
	return readRouteLogicalActivation(ctx, st, applied, actual.Index, policy.Identity.Group, policy.Identity.Cluster)
}

func readRouteLogicalActivation(ctx context.Context, st routeActivationStore, applied, config, group uint64, lineage [16]byte) (store.MVCCActivation, error) {
	logical, found, err := st.ReadMVCCActivation(ctx)
	if err != nil || !found || logical.Index > applied || logical.ConfigurationIndex > config ||
		logical.Group != group || logical.Lineage != lineage {
		return store.MVCCActivation{}, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	return logical, nil
}

// RouteScopedMigrationManifest is the digest of the exact required rule set.
// Adding or changing a component requires a new protocol generation.
func RouteScopedMigrationManifest() [32]byte {
	return store.RouteScopedMigrationManifest()
}

func stableMigrationConfiguration(conf raftengine.NativeConfiguration) bool {
	return conf.Index != 0 && len(conf.Voters) != 0 && len(conf.VotersOutgoing) == 0 && len(conf.LearnersNext) == 0 && !conf.AutoLeave
}

func MarshalRouteScopedMigrationActivation(cmd RouteScopedMigrationActivation) ([]byte, error) {
	if !cmd.validLogicalActivation() ||
		cmd.Lineage == [16]byte{} || cmd.Attempt == [32]byte{} || cmd.DrainFence == [32]byte{} ||
		cmd.Manifest != RouteScopedMigrationManifest() || !stableMigrationConfiguration(cmd.Configuration) {
		return nil, errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	body, err := json.Marshal(cmd)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(body) > maxMarshaledCommandSize-len(raftengine.RouteScopedMigrationFrame) {
		return nil, errors.New("route-scoped migration activation command is too large")
	}
	return append([]byte(raftengine.RouteScopedMigrationFrame), body...), nil
}

func (cmd RouteScopedMigrationActivation) validLogicalActivation() bool {
	logical := cmd.LogicalActivation
	return logical.Group == cmd.Group && logical.Lineage == cmd.Lineage && logical.Term != 0 && logical.EntryDigest != [32]byte{} &&
		logical.ConfigurationIndex != 0 && logical.Index > logical.ConfigurationIndex && logical.ConfigurationIndex <= cmd.Configuration.Index
}

// DecodeRouteScopedMigrationActivation accepts only complete canonical frames.
// Approval verification requires independently provisioned group trust.
func DecodeRouteScopedMigrationActivation(frame []byte) (RouteScopedMigrationActivation, error) {
	var cmd RouteScopedMigrationActivation
	prefix := []byte(raftengine.RouteScopedMigrationFrame)
	if !bytes.HasPrefix(frame, prefix) || len(frame) > maxMarshaledCommandSize {
		return cmd, errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	if err := json.Unmarshal(frame[len(prefix):], &cmd); err != nil {
		return cmd, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	canonical, err := MarshalRouteScopedMigrationActivation(cmd)
	if err != nil || len(cmd.Authorization) == 0 || !bytes.Equal(frame, canonical) {
		return cmd, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	return cmd, nil
}
