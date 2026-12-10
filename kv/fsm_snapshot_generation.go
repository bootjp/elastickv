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
	f.InvalidateTTLInlineRecoveryProof()
	if err := restorer.RestoreRaftSnapshotCandidateTail(br, index, commit, stamp, func(st store.MVCCStore) error {
		candidate := newKVFSMWithHLC(st, NewHLC(), WithActiveTimestampTracker(NewActiveTimestampTracker()), WithRouteHistory(f.routes, f.shardGroupID),
			WithMVCCActivationAuthorizer(f.mvccActivationAuthorizer), WithMVCCLearnerCompletionAuthorizer(f.mvccLearnerAuthorizer),
			WithRaftBootstrapIdentity(f.raftBootstrapIdentity.Cluster, f.raftBootstrapIdentity.Group))
		candidate.ttlInlineCapabilityDisabled = f.ttlInlineCapabilityDisabled
		if err := candidate.reloadMigrationConfiguration(context.Background()); err != nil {
			return err
		}
		if err := candidate.restoreSnapshotRuntime(ceiling, cutover, checkpoint); err != nil {
			return err
		}
		return apply(candidate)
	}, complete); err != nil {
		return errors.WithStack(err)
	}
	if err := f.reloadMigrationConfiguration(context.Background()); err != nil {
		return err
	}
	return f.restoreSnapshotRuntime(ceiling, cutover, checkpoint)
}
