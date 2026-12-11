package kv

import (
	"bufio"
	"context"
	"io"

	"github.com/bootjp/elastickv/internal/encryption"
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
		candidate, target, err := f.prepareSnapshotTailCandidate(st, index, ceiling, cutover, checkpoint)
		if err != nil {
			return err
		}
		if err := apply(target); err != nil {
			return err
		}
		finalCheckpoint = candidate.encryptionCheckpoint
		if encrypted, ok := target.(*encryptedSnapshotCandidate); ok {
			publishEncryption, err = encrypted.prepareEncryptionPublication()
		}
		return err
	}, complete); err != nil {
		return errors.WithStack(err)
	}
	return f.restorePublishedSnapshotTail(ceiling, cutover, finalCheckpoint, publishEncryption)
}

func (f *kvFSM) restorePublishedSnapshotTail(ceiling, cutover uint64, checkpoint encryption.SnapshotCheckpoint, publishEncryption func() error) error {
	f.InvalidateTTLInlineRecoveryProof()
	if publishEncryption != nil {
		if err := publishEncryption(); err != nil {
			return errors.Wrap(err, "publish received snapshot encryption")
		}
	}
	if err := f.reloadMigrationConfiguration(context.Background()); err != nil {
		return err
	}
	return f.restoreSnapshotRuntime(ceiling, cutover, checkpoint)
}
