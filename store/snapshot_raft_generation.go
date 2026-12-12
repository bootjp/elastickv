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

// SnapshotGenerationReader exposes the selected generation for synchronous
// runtime finalization while public store operations are fenced.
type SnapshotGenerationReader interface {
	selectedSnapshotMetadataReader
	encryption.WriterRegistryReader
}

type selectedSnapshotReader struct {
	selectedSnapshotMetadataReader
	encryption.WriterRegistryReader
}

type selectedSnapshotMetadataReader interface {
	MVCCPointReader
	MigrationTargetReadinessReader
	RaftControlMetadataReader
	LastCommitTS() uint64
	LoadEncryptionSnapshotCheckpoint() (encryption.SnapshotCheckpoint, bool, error)
}

type snapshotCandidateTail struct {
	prepareRuntime     func(SnapshotGenerationReader) error
	finalizeRuntime    func(SnapshotGenerationReader) error
	retirementCompiler VersionRetirementCompiler
	commit             uint64
	apply              func(MVCCStore) error
	cipher             *encryption.Cipher
	sidecarChanged     bool
	checkExchange      func() error
	onExchange         func()
}

type MVCCSnapshotTailResealEpochProvider func(context.Context, MVCCActivation, *encryption.Cipher, uint32) (*encryption.MVCCResealReservation, error)

// WithMVCCSnapshotTailResealEpochProvider supplies durable restore reservations
// against the isolated cipher used to replay a received snapshot's suffix.
func WithMVCCSnapshotTailResealEpochProvider(reserve MVCCSnapshotTailResealEpochProvider) PebbleStoreOption {
	return func(s *pebbleStore) { s.snapshotTailResealEpoch = reserve }
}

func (s *pebbleStore) RestoreRaftSnapshotCandidateTail(r io.Reader, index, commit uint64, stamp []byte,
	apply func(MVCCStore) error, complete func() error,
) error {
	return s.restoreRaftSnapshotCandidateTail(r, index, commit, stamp, &snapshotCandidateTail{commit: commit, apply: apply}, complete, nil)
}

func (s *pebbleStore) RestoreRaftSnapshotCandidateTailChecked(r io.Reader, index, commit uint64, stamp []byte,
	apply func(MVCCStore) error, complete func() error, checkpoint encryption.SnapshotCheckpoint,
	compiler VersionRetirementCompiler, finalizeRuntime func(SnapshotGenerationReader) error,
) error {
	if finalizeRuntime == nil || compiler == nil {
		return errors.New("received snapshot requires a runtime finalizer and retirement compiler")
	}
	tail := &snapshotCandidateTail{commit: commit, apply: apply, finalizeRuntime: finalizeRuntime, retirementCompiler: compiler}
	return s.restoreRaftSnapshotCandidateTail(r, index, commit, stamp, tail, complete, &checkpoint)
}

func (s *pebbleStore) restoreRaftSnapshotCandidateTail(r io.Reader, index, commit uint64, stamp []byte,
	tail *snapshotCandidateTail, complete func() error, checkpoint *encryption.SnapshotCheckpoint,
) error {
	if index == 0 || commit < index || len(stamp) == 0 || tail.apply == nil || complete == nil {
		return errors.New("snapshot candidate requires a committed tail and a generation stamp")
	}
	return s.restoreSnapshotWithCommit(r, nil, &snapshotRestoreCommit{index: index, stamp: stamp, complete: complete, tail: tail,
		checkpoint: checkpoint})
}

func (s *pebbleStore) applySnapshotCandidateTail(dir string, tail *snapshotCandidateTail, stamp *[]byte) (metadata *pebbleSnapshotMetadata, retErr error) {
	candidate, err := s.openSnapshotTailCandidate(dir, stamp)
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, candidate.Close()) }()
	if err := tail.apply(candidate); err != nil {
		return nil, err
	}
	// Replay can change both the policy floor and the candidate's cipher.
	if err := candidate.verifyMigrationReaderFloor(candidate.db); err != nil {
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
	if err := candidate.prepareSnapshotCandidateWriter(); err != nil {
		return nil, err
	}
	tail.cipher = candidate.cipher
	tail.sidecarChanged = candidate.snapshotSidecarChanged
	tail.prepareRuntime = candidate.snapshotTailPrepare
	tail.checkExchange = candidate.snapshotCheckExchange
	tail.onExchange = candidate.snapshotOnExchange
	return &observed, nil
}

func (s *pebbleStore) prepareSnapshotCandidateWriter() error {
	if s.snapshotPrepareWriter == nil {
		return nil
	}
	return errors.Wrap(s.snapshotPrepareWriter(&pebbleWriterRegistry{s: s}), "prepare candidate Raft writer")
}

// The stage is either a sibling of the live database or a child of its
// private restore workspace. Keep the existing kernel path for sibling stages.
func (s *pebbleStore) openSnapshotTailCandidate(dir string, stamp *[]byte) (*pebbleStore, error) {
	var owner *PebbleLifecycle
	var err error
	if filepath.Dir(dir) == s.parent.path {
		s.parent.refs.Add(1)
		owner, err = acquirePinnedPebbleLifecycle(s.parent, dir, true)
	} else {
		owner, err = acquireResolvedPebbleLifecycle(dir, true)
	}
	if err != nil {
		return nil, err
	}
	info, err := atomicdir.Lstat(owner.dir)
	if err != nil || !info.IsDir() {
		return nil, errors.Join(errors.New("invalid snapshot tail candidate directory"), err, owner.Close())
	}
	return owner.openInFormat(s.keys, s.snapshotTailOptions(stamp))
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
func (s *pebbleStore) exchangeRaftSnapshotGeneration(candidate string, keys pebbleKeyFormat, expected *pebbleSnapshotMetadata, commit *snapshotRestoreCommit) (retErr error) {
	parent := filepath.Dir(s.dir)
	exchange := filepath.Join(parent, atomicdir.SnapshotGenerationSwapDir)
	if err := checkSnapshotGenerationExchange(exchange, commit.tail); err != nil {
		return err
	}
	if err := moveRaftSnapshotCandidate(s.dir, candidate, exchange); err != nil {
		return errors.WithStack(err)
	}
	// The pinned parent is itself a kernel path (Darwin inode or Linux fd).
	// Open it directly for both barriers, without looking up its lexical parent.
	if err := syncRestoreDirectory(parent); err != nil {
		return err
	}
	if err := s.exchangeClosedStore(exchange); err != nil {
		return err
	}
	commit.tail.notifyExchanged()
	// The canonical directory now contains the selected generation. On failure
	// leave both directories for WAL recovery and retire the live handle.
	published := false
	defer func() {
		if !published {
			s.restoreFence = errors.Join(errPebbleRestoreRecoveryRequired, retErr)
			retErr = errors.Join(retErr, s.closeStoreDBLocked())
		}
	}()
	s.keys = keys
	if err := syncRestoreDirectory(parent); err != nil {
		return err
	}
	if err := s.reopenStoreDB(s.dir); err != nil {
		return err
	}
	if err := s.completeSelectedSnapshotGeneration(expected, commit); err != nil {
		return err
	}
	s.restoreFence = nil
	published = true
	return nil
}

func (tail *snapshotCandidateTail) notifyExchanged() {
	if tail != nil && tail.onExchange != nil {
		tail.onExchange()
	}
}

func checkSnapshotGenerationExchange(exchange string, tail *snapshotCandidateTail) error {
	if _, err := atomicdir.Lstat(exchange); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(errors.New("an unresolved FSM snapshot exchange exists"), err)
	}
	if tail != nil && tail.checkExchange != nil {
		return errors.Wrap(tail.checkExchange(), "validate received snapshot publication")
	}
	return nil
}

func (s *pebbleStore) completeSelectedSnapshotGeneration(expected *pebbleSnapshotMetadata, commit *snapshotRestoreCommit) error {
	tail := commit.tail
	if tail == nil {
		if err := s.reloadInstalledSnapshot(expected); err != nil {
			return err
		}
		return errors.WithStack(commit.complete())
	}

	// Verify the selected metadata against the candidate keys before the WAL
	// receipt authorizes publication of encryption and FSM runtime state.
	view := s.selectedSnapshotRuntimeView(tail)
	if err := view.loadInstalledSnapshot(expected); err != nil {
		return err
	}
	if err := prepareSelectedSnapshotRuntime(view, tail); err != nil {
		return err
	}
	if err := completeSnapshotReceipt(commit, tail); err != nil {
		return err
	}
	if err := s.finalizeSelectedSnapshotRuntime(view, tail); err != nil {
		return err
	}
	s.publishInstalledSnapshot(view)
	return nil
}

func completeSnapshotReceipt(commit *snapshotRestoreCommit, tail *snapshotCandidateTail) error {
	if err := commit.complete(); err != nil {
		if tail.sidecarChanged {
			return errors.Join(err, encryption.ErrSidecarBehindRaftLog)
		}
		return errors.WithStack(err)
	}
	return nil
}

func prepareSelectedSnapshotRuntime(view *pebbleStore, tail *snapshotCandidateTail) error {
	if tail.prepareRuntime == nil {
		return nil
	}
	reader := selectedSnapshotReader{view, &pebbleWriterRegistry{s: view}}
	return errors.Wrap(tail.prepareRuntime(reader), "prepare received snapshot runtime")
}

func (s *pebbleStore) selectedSnapshotRuntimeView(tail *snapshotCandidateTail) *pebbleStore {
	view := &pebbleStore{dir: s.dir, db: s.db, keys: s.keys, cipher: tail.cipher,
		log: s.log, versionRetirement: s.versionRetirement}
	if tail.retirementCompiler != nil {
		view.versionRetirement.compiler = tail.retirementCompiler
	}
	return view
}

// Keep lifecycle ownership while releasing the DB and metadata locks around
// callbacks. Encryption callbacks may synchronously check the public store,
// which must fail closed. Only the private reader can access the selected DB.
func (s *pebbleStore) finalizeSelectedSnapshotRuntime(view *pebbleStore, tail *snapshotCandidateTail) error {
	if tail.finalizeRuntime == nil {
		return nil
	}
	s.finalizingSnapshot.Store(true)
	s.restoreFence = errPebbleSnapshotFinalizing
	s.db = nil
	s.mtx.Unlock()
	s.dbMu.Unlock()
	defer func() {
		view.dbMu.Lock()
		view.mtx.Lock()
		s.dbMu.Lock()
		s.mtx.Lock()
		s.db, view.db = view.db, nil
		view.restoreFence = pebble.ErrClosed
		view.mtx.Unlock()
		view.dbMu.Unlock()
	}()
	reader := selectedSnapshotReader{view, &pebbleWriterRegistry{s: view}}
	return errors.Wrap(tail.finalizeRuntime(reader), "finalize received snapshot runtime")
}

// SetSnapshotCandidateRuntimePreparer registers writer preparation on the
// synced private candidate and runtime validation on the reopened generation.
func SetSnapshotCandidateRuntimePreparer(st MVCCStore, sidecarChanged bool, prepareWriter func(encryption.WriterRegistryReader) error,
	prepare func(SnapshotGenerationReader) error,
) error {
	s, err := snapshotCandidateStore(st)
	if err != nil {
		return err
	}
	s.snapshotPrepareWriter = prepareWriter
	s.snapshotTailPrepare = prepare
	s.snapshotSidecarChanged = sidecarChanged
	return nil
}

// SetSnapshotCandidateExchangeCallbacks registers the last validation before
// exchange and an infallible notification immediately after it. Both run under
// the live store locks and the caller's encryption guard.
func SetSnapshotCandidateExchangeCallbacks(st MVCCStore, check func() error, onExchange func()) error {
	s, err := snapshotCandidateStore(st)
	if err != nil {
		return err
	}
	s.snapshotCheckExchange = check
	s.snapshotOnExchange = onExchange
	return nil
}

// exchangeClosedStore requires the caller to hold dbMu and maintenanceMu.
// The caller owns the parent-directory sync and final reopen after exchange.
func (s *pebbleStore) exchangeClosedStore(candidate string) error {
	if err := s.closeStoreDBLocked(); err != nil {
		return err
	}
	if err := atomicdir.Exchange(s.dir, candidate); err != nil {
		return errors.Join(err, s.reopenStoreDB(s.dir))
	}
	return nil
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
	if s.snapshotTailReseal == nil || s.snapshotTailReseal.KeyID() != keyID {
		reservation, err := s.reserveSnapshotTailWrite(keyID)
		if err != nil {
			return 0, [encryption.NonceSize]byte{}, err
		}
		s.snapshotTailReseal = reservation
	}
	nonce, err := s.snapshotTailReseal.Next()
	return keyID, nonce, errors.WithStack(err)
}

func (s *pebbleStore) reserveSnapshotTailWrite(keyID uint32) (*encryption.MVCCResealReservation, error) {
	activation, ok, err := s.readMVCCActivation(s.db)
	if err != nil || !ok {
		return nil, errors.Join(errors.New("received snapshot tail requires a verified MVCC restore nonce grant for a new storage key"), err)
	}
	reservation, err := s.reserveSnapshotTailEpoch(activation, keyID)
	if err != nil {
		return nil, err
	}
	if reservation == nil || reservation.KeyID() != keyID {
		return nil, errors.New("received snapshot tail restore grant does not cover the active storage key")
	}
	return reservation, nil
}

func (s *pebbleStore) reserveSnapshotTailEpoch(activation MVCCActivation, keyID uint32) (*encryption.MVCCResealReservation, error) {
	ctx := context.Background()
	if s.snapshotTailResealEpoch != nil {
		reservation, err := s.snapshotTailResealEpoch(ctx, activation, s.cipher, keyID)
		return reservation, errors.WithStack(err)
	}
	reseal, err := s.beginMVCCReseal(ctx, activation, encryption.MVCCResealRestore)
	if err != nil {
		return nil, err
	}
	return reseal.reservation, nil
}
