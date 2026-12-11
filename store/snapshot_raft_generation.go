package store

import (
	"context"
	"io"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

type snapshotCandidateTail struct {
	commit uint64
	apply  func(MVCCStore) error
}

type MVCCSnapshotTailResealEpochProvider func(context.Context, MVCCActivation, *encryption.Cipher) (*encryption.MVCCResealReservation, error)

// WithMVCCSnapshotTailResealEpochProvider supplies durable restore reservations
// against the isolated cipher used to replay a received snapshot's suffix.
func WithMVCCSnapshotTailResealEpochProvider(reserve MVCCSnapshotTailResealEpochProvider) PebbleStoreOption {
	return func(s *pebbleStore) { s.snapshotTailResealEpoch = reserve }
}

func (s *pebbleStore) RestoreRaftSnapshotCandidateTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(MVCCStore) error, complete func() error,
) error {
	if index == 0 || commit < index || len(stamp) == 0 || apply == nil || complete == nil {
		return errors.New("snapshot candidate requires a committed tail and a generation stamp")
	}
	tail := &snapshotCandidateTail{commit: commit, apply: apply}
	return s.restoreSnapshotWithCommit(r, nil, &snapshotRestoreCommit{index: index, stamp: stamp, complete: complete, tail: tail})
}

func (s *pebbleStore) applySnapshotCandidateTail(dir string, tail snapshotCandidateTail, stamp *[]byte) (metadata *pebbleSnapshotMetadata, retErr error) {
	candidate, err := newPebbleStoreInFormat(dir, s.keys, s.snapshotTailOptions(stamp))
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, candidate.Close()) }()
	if err := tail.apply(candidate); err != nil {
		return nil, err
	}
	if err := candidate.SetDurableAppliedIndex(tail.commit); err != nil {
		return nil, err
	}
	if err := candidate.SyncRaftStartup(); err != nil {
		return nil, err
	}
	observed, err := readPebbleMetadata(formattedSnapshotMetadata{candidate.db, candidate.keys})
	if err != nil {
		return nil, err
	}
	if !observed.AppliedIndexPresent || observed.AppliedIndex != tail.commit {
		return nil, errors.New("applied index differs from the snapshot candidate commit")
	}
	return &observed, nil
}

func (s *pebbleStore) snapshotTailOptions(stamp *[]byte) PebbleStoreOption {
	return func(candidate *pebbleStore) {
		candidate.log = s.log
		candidate.snapshotTailCandidate = true
		candidate.snapshotTailStamp = stamp
		if s.activeStorageKeyID != nil {
			candidate.snapshotTailDurableKey, _ = s.activeStorageKeyID()
		}
		candidate.cipher, candidate.nonceFactory, candidate.activeStorageKeyID = s.cipher, s.nonceFactory, s.activeStorageKeyID
		candidate.storageEnvelopeActive, candidate.storageEnvelopeV2Active = s.storageEnvelopeActive, s.storageEnvelopeV2Active
		candidate.mvccResealEpoch = s.mvccResealEpoch
		candidate.snapshotTailResealEpoch = s.snapshotTailResealEpoch
		candidate.sstIngestSnapshots = s.sstIngestSnapshots
		candidate.sstIngestTargetFileBytes = s.sstIngestTargetFileBytes
		candidate.redisKeyIndex = s.redisKeyIndex
		candidate.fsmApplyWriteOpts = pebble.Sync
	}
}

type formattedSnapshotMetadata struct {
	source pebbleUint64Getter
	keys   pebbleKeyFormat
}

func (f formattedSnapshotMetadata) Get(key []byte) ([]byte, io.Closer, error) {
	value, closer, err := f.source.Get(f.keys.meta(key))
	return value, closer, errors.WithStack(err)
}

// The generation stamp moves with the FSM. The Raft owner keeps the other
// directory until the canonical WAL and its recovery receipt are durable.
func (s *pebbleStore) exchangeRaftSnapshotGeneration(candidate string, keys pebbleKeyFormat, expected *pebbleSnapshotMetadata) error {
	parent := filepath.Dir(s.dir)
	exchange := filepath.Join(parent, atomicdir.SnapshotGenerationSwapDir)
	if _, err := atomicdir.Lstat(exchange); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(errors.New("an unresolved FSM snapshot exchange exists"), err)
	}
	if err := atomicdir.RenameSibling(candidate, exchange); err != nil {
		return errors.WithStack(err)
	}
	if err := syncPebbleDirectory(parent); err != nil {
		return err
	}
	if err := s.db.Close(); err != nil {
		return errors.WithStack(err)
	}
	s.db = nil
	if s.cache != nil {
		s.cache.Unref()
		s.cache = nil
	}
	if err := atomicdir.Exchange(s.dir, exchange); err != nil {
		return errors.Join(err, s.reopenStoreDB(s.dir))
	}
	s.keys = keys
	if err := syncPebbleDirectory(parent); err != nil {
		return err
	}
	if err := s.reopenStoreDB(s.dir); err != nil {
		return err
	}
	return s.reloadInstalledSnapshot(expected)
}

// SetSnapshotCandidateGenerationStamp replaces the initial stamp after
// Raft authenticates the encryption state produced by the committed tail.
func SetSnapshotCandidateGenerationStamp(st MVCCStore, stamp []byte) error {
	s, ok := st.(*pebbleStore)
	if !ok || s.snapshotTailStamp == nil || len(stamp) == 0 {
		return errors.New("expected an isolated Pebble snapshot candidate and a generation stamp")
	}
	*s.snapshotTailStamp = stamp
	return nil
}

// SnapshotCandidateEncryptionPath exposes only the isolated generation's
// directory. Its sidecar is durable across the directory exchange.
func SnapshotCandidateEncryptionPath(st MVCCStore) (string, error) {
	s, err := snapshotCandidateStore(st)
	if err != nil {
		return "", err
	}
	return filepath.Join(s.dir, ".received-tail-encryption.json"), nil
}

func snapshotCandidateStore(st MVCCStore) (*pebbleStore, error) {
	s, ok := st.(*pebbleStore)
	if !ok || !s.snapshotTailCandidate {
		return nil, errors.New("expected an isolated Pebble snapshot candidate")
	}
	return s, nil
}

// ConfigureSnapshotCandidateEncryption replaces the key view and write gates
// before applying the candidate tail. For a key whose normal nonce epoch is
// already durable, the candidate consumes the process's existing counter.
func ConfigureSnapshotCandidateEncryption(st MVCCStore, cipher *encryption.Cipher, cache *encryption.StateCache) error {
	s, err := snapshotCandidateStore(st)
	if err != nil {
		return err
	}
	if s.cipher != nil {
		if cipher == nil {
			return errors.New("encrypted received snapshot candidate requires an isolated cipher")
		}
		s.cipher = cipher
		if reserve := s.snapshotTailResealEpoch; reserve != nil {
			s.mvccResealEpoch = func(ctx context.Context, activation MVCCActivation, purpose encryption.MVCCResealPurpose) (*encryption.MVCCResealReservation, error) {
				if purpose != encryption.MVCCResealRestore {
					return nil, errors.New("received snapshot tail requires a restore nonce grant")
				}
				return reserve(ctx, activation, cipher)
			}
		}
	}
	s.activeStorageKeyID = cache.ActiveStorageKeyID
	s.storageEnvelopeActive = cache.StorageEnvelopeActive
	return nil
}

// A tail-installed storage key has no durable normal nonce epoch yet. Use the
// independently provisioned restore writer and its durable nonce allocation.
// This also protects nonce uniqueness if the speculative generation is lost.
func (s *pebbleStore) snapshotTailWriteNonce(keyID uint32) (uint32, [encryption.NonceSize]byte, error) {
	if keyID == s.snapshotTailDurableKey {
		nonce, err := s.nonceFactory.Next()
		return keyID, nonce, errors.WithStack(err)
	}
	if s.snapshotTailReseal == nil {
		activation, ok, err := s.readMVCCActivation(s.db)
		if err != nil || !ok {
			return 0, [encryption.NonceSize]byte{}, errors.Join(errors.New("received snapshot tail requires a verified MVCC restore nonce grant for a new storage key"), err)
		}
		s.snapshotTailReseal, err = s.beginMVCCReseal(context.Background(), activation, encryption.MVCCResealRestore)
		if err != nil {
			return 0, [encryption.NonceSize]byte{}, err
		}
	}
	reservation := s.snapshotTailReseal.reservation
	nonce, err := reservation.Next()
	return reservation.KeyID(), nonce, err
}
