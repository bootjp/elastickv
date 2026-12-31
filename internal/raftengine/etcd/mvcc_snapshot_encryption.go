package etcd

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
)

func (s *nativeRaftStorage) bindReceivedSnapshotEncryption(stamp []byte, prepared *encryption.PreparedSnapshotEncryption) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.mvccJournal
	var g mvccSnapshotGeneration
	if err := json.Unmarshal(stamp, &g); err != nil {
		return nil, errors.WithStack(err)
	}
	if err := g.authenticate(j.certificate); err != nil {
		return nil, err
	}
	if err := prepared.Validate(g.Next.Boundary.SnapshotIndex, g.Next.Boundary.Commit); err != nil {
		return nil, errors.WithStack(err)
	}
	g.Encryption = prepared
	return j.encodeSnapshotGeneration(g)
}

// RecoverSelectedSnapshotEncryption repairs a missing sidecar publication
// before write wiring reads the cutover or allocates ordinary nonce epochs.
func RecoverSelectedSnapshotEncryption(ctx context.Context, dir, provisionDir string, group, replica uint64,
	sidecarPath string, kek encryption.KEKUnwrapper,
) (err error) {
	path := filepath.Join(dir, "fsm.db", atomicdir.SnapshotGenerationFile)
	if _, err := atomicdir.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return errors.WithStack(err)
	}
	owner, err := AcquireRaftDirectoryOwnership(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	recovery, err := OpenMVCCRecovery(dir, provisionDir, group, replica, owner)
	if err != nil {
		return err
	}
	if recovery == nil {
		return errors.New("selected snapshot generation requires MVCC recovery provisioning")
	}
	return recovery.journal.recoverSnapshotEncryption(ctx, sidecarPath, kek)
}

func (j *mvccWALJournal) recoverSnapshotEncryption(ctx context.Context, sidecarPath string, kek encryption.KEKUnwrapper) error {
	// Sidecar recovery can publish a selected generation before Engine.Open.
	if err := j.checkStartupVersion(); err != nil {
		return err
	}
	var g mvccSnapshotGeneration
	if err := readMVCCWALJournalRecord(filepath.Join(j.dir, "fsm.db"), atomicdir.SnapshotGenerationFile, &g); err != nil {
		return err
	}
	if err := g.authenticate(j.certificate); err != nil {
		return err
	}
	if g.Encryption == nil {
		return nil
	}
	b := g.Next.Boundary
	return errors.WithStack(g.Encryption.Recover(sidecarPath, kek, b.SnapshotIndex, b.Commit, func() error {
		return j.verifySnapshotEncryptionSelection(ctx, g)
	}))
}

// A publication interrupted at the directory exchange can only have its
// original WAL receipt or the first receipt of the selected generation.
func (j *mvccWALJournal) verifySnapshotEncryptionSelection(ctx context.Context, g mvccSnapshotGeneration) error {
	var current mvccWALRecoveryReceipt
	if err := readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &current); err != nil {
		return err
	}
	if current != g.Previous && current != g.Next {
		return errors.New("unpublished snapshot sidecar does not match the current WAL receipt")
	}
	if _, err := atomicdir.Lstat(filepath.Join(j.dir, mvccWALPrepareFile)); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(errors.New("unpublished snapshot sidecar has an unresolved WAL preparation"), err)
	}
	return j.publishReceivedWAL(ctx, g.Next)
}
