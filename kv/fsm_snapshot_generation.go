package kv

import (
	"bufio"
	"context"
	"io"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

func (f *kvFSM) RestoreRaftSnapshotGenerationTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(raftengine.StateMachine) error, complete func() error,
) error {
	restorer, ok := f.store.(interface {
		RestoreRaftSnapshotCandidateTail(io.Reader, uint64, uint64, []byte, func(store.MVCCStore) error, func() error) error
	})
	if !ok || f.migrationCaptureShadow != nil {
		return errors.Wrap(store.ErrNotSupported, "isolate the received snapshot's committed suffix")
	}
	br := bufio.NewReader(r)
	ceiling, cutover, checkpoint, err := ReadSnapshotHeaderWithCheckpoint(br)
	if err != nil {
		return errors.WithStack(err)
	}
	var publishEncryption func() error
	finalCheckpoint := checkpoint
	if err := restorer.RestoreRaftSnapshotCandidateTail(br, index, commit, stamp, func(st store.MVCCStore) error {
		applier, seal, cipher, err := f.forkSnapshotEncryption(st, index, cutover, checkpoint)
		if err != nil {
			return err
		}
		candidate := newKVFSMWithHLC(st, NewHLC(), WithActiveTimestampTracker(NewActiveTimestampTracker()), WithRouteHistory(f.routes, f.shardGroupID),
			WithMVCCActivationAuthorizer(f.mvccActivationAuthorizer), WithMVCCLearnerCompletionAuthorizer(f.mvccLearnerAuthorizer),
			WithRaftBootstrapIdentity(f.raftBootstrapIdentity.Cluster, f.raftBootstrapIdentity.Group))
		var target raftengine.StateMachine = candidate
		if applier != nil {
			candidate.encryption = applier
			target = &encryptedSnapshotCandidate{kvFSM: candidate, applier: applier, cipher: cipher}
		}
		candidate.ttlInlineCapabilityDisabled = f.ttlInlineCapabilityDisabled
		if err := candidate.reloadMigrationConfiguration(context.Background()); err != nil {
			return err
		}
		if err := candidate.restoreSnapshotRuntime(ceiling, cutover, checkpoint); err != nil {
			return err
		}
		if err := apply(target); err != nil {
			return err
		}
		finalCheckpoint = candidate.encryptionCheckpoint
		if seal != nil {
			publishEncryption, err = seal()
		}
		return err
	}, complete); err != nil {
		return errors.WithStack(err)
	}
	f.InvalidateTTLInlineRecoveryProof()
	if publishEncryption != nil {
		if err := publishEncryption(); err != nil {
			return errors.Wrap(err, "publish received snapshot encryption")
		}
	}
	if err := f.reloadMigrationConfiguration(context.Background()); err != nil {
		return err
	}
	return f.restoreSnapshotRuntime(ceiling, cutover, finalCheckpoint)
}
