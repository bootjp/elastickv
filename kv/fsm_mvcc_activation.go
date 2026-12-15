package kv

import (
	"bytes"
	"context"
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
