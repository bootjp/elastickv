package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"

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
		sameCapabilityIDs(want.Learners, got.Learners) && sameCapabilityIDs(want.LearnersNext, got.LearnersNext) && slices.Equal(want.Members, got.Members)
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
	Group                  uint64
	Lineage                [16]byte
	Configuration          raftengine.NativeConfiguration
	Attempt                [32]byte
	DrainFence             [32]byte
	LogicalActivationIndex uint64
	Manifest               [32]byte
	Authorization          []byte
}

// RouteScopedMigrationManifest is the digest of the exact required rule set.
// Adding or changing a component requires a new protocol generation.
func RouteScopedMigrationManifest() [32]byte {
	return sha256.Sum256([]byte("elastickv/migration/v4/apply,physical-v1,physical-v2,route-selectors,history-holds,scoped-absence-events,local-adoption,snapshot"))
}

func stableMigrationConfiguration(conf raftengine.NativeConfiguration) bool {
	return conf.Index != 0 && len(conf.Voters) != 0 && len(conf.VotersOutgoing) == 0 && len(conf.LearnersNext) == 0 && !conf.AutoLeave
}

func MarshalRouteScopedMigrationActivation(cmd RouteScopedMigrationActivation) ([]byte, error) {
	if cmd.Lineage == [16]byte{} || cmd.Attempt == [32]byte{} || cmd.DrainFence == [32]byte{} || cmd.LogicalActivationIndex == 0 ||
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

func (f *kvFSM) applyRouteScopedMigrationActivation(ctx context.Context, data []byte) any {
	activation, err := DecodeRouteScopedMigrationActivation(data)
	if err != nil {
		return haltErr(errors.Mark(err, ErrRaftEntryApply))
	}
	applier, ok := f.store.(store.RaftEntryApplier)
	if !ok || !matchesMVCCActivationEntry(f.pendingApplyIdentity, activation.Configuration.Index, f.pendingApplyIdx, data) {
		return haltErr(errors.Mark(errors.WithStack(ErrMVCCActivationUnauthorized), ErrRaftEntryApply))
	}
	disabled := errors.New("route-scoped migration activation unavailable")
	err = applier.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(ctx context.Context) error {
		if err := f.CheckRouteScopedMigrationActivation(ctx, activation); err != nil {
			return err
		}
		// Keep the protocol gate independent of the readiness verdict.
		return disabled
	})
	if err == nil {
		err = disabled
	}
	return haltErr(errors.Mark(err, ErrRaftEntryApply))
}

func (f *kvFSM) matchesRouteScopedMigrationConfiguration(activation RouteScopedMigrationActivation) bool {
	return activation.Group == f.raftBootstrapIdentity.Group && activation.Lineage == f.raftBootstrapIdentity.Cluster &&
		stableMigrationConfiguration(activation.Configuration) && f.pendingNativeConfiguration != nil &&
		MVCCActivationConfigurationMatches(activation.Configuration, *f.pendingNativeConfiguration)
}

func checkLogicalActivation(ctx context.Context, st store.MVCCActivationStore, activation RouteScopedMigrationActivation, applied, configurationIndex uint64) error {
	logical, present, err := st.ReadMVCCActivation(ctx)
	if err != nil || !present || logical.Group != activation.Group || logical.Lineage != activation.Lineage ||
		logical.Index != activation.LogicalActivationIndex || logical.Index > applied || logical.ConfigurationIndex > configurationIndex {
		return errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	return nil
}

// CheckRouteScopedMigrationActivation checks the pre-entry durable cut inside
// ApplyRaftEntry, before its caller stages progress, a marker or a policy floor.
func (f *kvFSM) CheckRouteScopedMigrationActivation(ctx context.Context, activation RouteScopedMigrationActivation) error {
	if !f.matchesRouteScopedMigrationConfiguration(activation) {
		return errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	st, ok := f.store.(interface {
		BootstrapMetadataReader
		store.MVCCActivationStore
		durableBootstrapIndex
		CheckRouteScopedMigrationJobs(context.Context, uint64, [32]byte) error
	})
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	applied, known, err := st.LastAppliedIndex()
	if err != nil || !known || applied >= f.pendingApplyIdx {
		return errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	policy, err := readAppliedBootstrapPolicy(ctx, st, f.raftBootstrapIdentity, applied)
	if err != nil {
		return err
	}
	if policy.Reservation != nil {
		return errors.WithStack(errMigrationRetirementActivationBusy)
	}
	if err := verifyProtectedLearnerNative(activation.Configuration, policy.Configuration); err != nil {
		return err
	}
	if err := checkLogicalActivation(ctx, st, activation, applied, policy.Configuration.Index); err != nil {
		return err
	}
	return errors.Wrap(st.CheckRouteScopedMigrationJobs(ctx, f.pendingApplyIdx, activation.DrainFence), "check route-scoped migration jobs")
}
