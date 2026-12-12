package encryption

import (
	"reflect"

	"github.com/cockroachdb/errors"
)

// SnapshotEncryptionPublisher validates the live baseline and publishes the
// prepared runtime while excluding live bootstrap and rotation.
type SnapshotEncryptionPublisher func(publishRuntime func()) error

// SealSnapshotEncryption returns recovery data only for a sidecar change.
// Both changed and unchanged candidates get a baseline-checking publisher.
type SealSnapshotEncryption func() (*PreparedSnapshotEncryption, SnapshotEncryptionPublisher, error)

// SnapshotCandidate forks the production applier onto the candidate registry
// and a sidecar inside the candidate directory. The keystore's immutable map
// is shared initially, with subsequent installs confined to the fork.
func (a *Applier) SnapshotCandidate(registry WriterRegistryStore, path string, index, cutover uint64, checkpoint SnapshotCheckpoint) (*Applier, SealSnapshotEncryption, error) {
	fork := *a
	fork.registry = registry
	fork.stateCache = NewStateCache()
	fork.raftCutoverWrapInstaller = nil
	fork.snapshotRaftWrap = nil
	fork.invalidateSnapshotRaftRegistration = nil
	fork.sealedSnapshot = nil
	base, baseline, err := a.snapshotCandidateBaseSidecar(index, cutover, checkpoint)
	if err != nil {
		return nil, nil, err
	}
	var baseKeys *map[uint32]*keyEntry
	fork.keystore, baseKeys = a.keystore.snapshotFork()
	if a.sidecarPath == "" {
		return &fork, nil, nil
	}
	fork.sidecarPath = path
	var candidateSidecar *Sidecar
	fork.snapshotCandidateSidecar = &candidateSidecar
	if err := fork.prepareSnapshotCandidateSidecar(baseline); err != nil {
		return nil, nil, err
	}

	initial := normalizedSnapshotSidecar(baseline)
	checkpointAdvanced := base != nil && baseline != nil && baseline.RaftAppliedIndex > base.RaftAppliedIndex
	return &fork, func() (*PreparedSnapshotEncryption, SnapshotEncryptionPublisher, error) {
		next := candidateSidecar
		changed := checkpointAdvanced || !reflect.DeepEqual(initial, next)
		publication := &snapshotPublication{live: a, baseKeys: baseKeys, base: base, next: next, changed: changed}
		if fork.keystore != nil {
			publication.nextKeys = fork.keystore.snap.Load()
		}
		prepared, err := publication.recoveryData(checkpointAdvanced, checkpoint)
		if err != nil {
			return nil, nil, err
		}
		fork.sealedSnapshot = publication
		return prepared, publication.publish, nil
	}, nil
}

func normalizedSnapshotSidecar(sidecar *Sidecar) *Sidecar {
	if sidecar == nil {
		return nil
	}
	normalized := *sidecar
	normalized.Version = SidecarVersion
	return &normalized
}

func (fork *Applier) prepareSnapshotCandidateSidecar(baseline *Sidecar) error {
	if baseline != nil {
		fork.snapshotCandidateBase = baseline.RaftAppliedIndex
		initial := *baseline
		initial.Version = SidecarVersion
		*fork.snapshotCandidateSidecar = &initial
		if err := WriteSidecar(fork.sidecarPath, &initial); err != nil {
			return err
		}
		fork.stateCache.RefreshFromSidecar(baseline)
	}
	return nil
}

func (a *Applier) snapshotCandidateBaseSidecar(index, cutover uint64, checkpoint SnapshotCheckpoint) (*Sidecar, *Sidecar, error) {
	if a.sidecarPath == "" {
		baseline, err := validateSnapshotEncryptionBase(nil, index, cutover, checkpoint)
		return nil, baseline, err
	}
	base, err := readOptionalSidecar(a.sidecarPath)
	if err != nil {
		return nil, nil, err
	}
	baseline, err := validateSnapshotEncryptionBase(base, index, cutover, checkpoint)
	return base, baseline, err
}

func readOptionalSidecar(path string) (*Sidecar, error) {
	sc, err := ReadSidecar(path)
	if IsNotExist(err) {
		return nil, nil
	}
	return sc, err
}

func validateSnapshotEncryptionBase(base *Sidecar, index, cutover uint64, checkpoint SnapshotCheckpoint) (*Sidecar, error) {
	if base == nil {
		if checkpoint.Index == 0 && cutover == 0 {
			return nil, nil
		}
		return nil, errors.New("received snapshot requires a local encryption baseline")
	}
	if base.RaftEnvelopeCutoverIndex != cutover {
		return nil, errors.New("local Raft envelope cutover differs from the received snapshot")
	}
	if checkpoint.Index != 0 {
		if checkpoint.Index > index || checkpoint.Index < base.RaftAppliedIndex {
			return nil, errors.New("received snapshot encryption checkpoint is outside the accepted snapshot range")
		}
		advanced := *base
		advanced.RaftAppliedIndex = checkpoint.Index
		want, err := SidecarCheckpoint(&advanced)
		if err != nil || checkpoint != want {
			return nil, errors.Join(errors.New("received snapshot encryption checkpoint differs from the local baseline"), err)
		}
		return &advanced, nil
	}
	return base, nil
}

type snapshotPublication struct {
	live               *Applier
	baseKeys, nextKeys *map[uint32]*keyEntry
	base, next         *Sidecar
	changed            bool
}

func (p *snapshotPublication) recoveryData(advanced bool, checkpoint SnapshotCheckpoint) (*PreparedSnapshotEncryption, error) {
	if !p.changed {
		return nil, nil
	}
	prepared, err := prepareSnapshotEncryption(p.base, p.next)
	if err == nil && advanced {
		prepared.Snapshot = &checkpoint
	}
	return prepared, err
}

// SnapshotGenerationGuard excludes live sidecar and key writers through replay,
// directory exchange, WAL receipt and runtime publication.
type SnapshotGenerationGuard struct {
	live           *Applier
	endChange      func()
	storageChanges bool
	storageLocked  bool
}

// LockSnapshotGeneration must run before taking any live store locks:
// a bootstrap or rotation holding sidecarMutation can access its registry.
// Candidate replay uses a private state cache, keystore and registry.
func (a *Applier) LockSnapshotGeneration() *SnapshotGenerationGuard {
	if a == nil || a.sidecarPath == "" {
		return nil
	}
	a.stateCache.sidecarMutation.Lock()
	if a.keystore != nil {
		a.keystore.writeMu.Lock()
	}
	g := &SnapshotGenerationGuard{live: a}
	if a.snapshotRegistrationAuthority {
		// Enter admission before Pebble takes its locks. The exchange callback
		// must only touch the in-memory registration gate under those locks.
		g.endChange = a.stateCache.beginEncryptionChange()
	}
	return g
}

func (g *SnapshotGenerationGuard) Release() {
	if g == nil {
		return
	}
	if g.storageLocked {
		g.live.stateCache.storageApply.Unlock()
	}
	if g.live.keystore != nil {
		g.live.keystore.writeMu.Unlock()
	}
	g.live.stateCache.sidecarMutation.Unlock()
	if g.endChange != nil {
		g.endChange()
	}
}

// ExchangeSnapshot serializes the directory exchange and writer revocation
// with direct storage commits and Raft nonce use across all groups. The
// caller holds the live store locks; writers take admission inside those locks.
func (g *SnapshotGenerationGuard) ExchangeSnapshot(exchange func() error) error {
	c := g.live.stateCache
	if g.live.snapshotRegistrationAuthority {
		c.snapshotWrites.Lock()
		defer c.snapshotWrites.Unlock()
	}
	if g.storageChanges {
		c.storageApply.Lock()
		g.storageLocked = true
		if c.storageApplyNeedsRecovery {
			return errors.Wrap(ErrEncryptionApply, "selected snapshot storage encryption requires recovery")
		}
	}
	if err := exchange(); err != nil {
		return err
	}
	if g.storageLocked {
		c.storageApplyNeedsRecovery = true
	}
	if !g.live.snapshotRegistrationAuthority {
		return nil
	}
	c.registrationMu.Lock()
	c.snapshotOwner.Store(g)
	c.registeredStorageDEKID.Store(0)
	c.registrationGeneration.Add(1)
	c.registrationMu.Unlock()
	if invalidate := g.live.invalidateSnapshotRaftRegistration; invalidate != nil {
		invalidate()
	}
	return nil
}

// WithSnapshotRaftRegistrationInvalidator revokes registration and advances
// the Raft callback generation under the process-wide snapshot write fence.
func WithSnapshotRaftRegistrationInvalidator(invalidate func()) ApplierOption {
	return func(a *Applier) { a.invalidateSnapshotRaftRegistration = invalidate }
}

// PreparePublication checks the sealed baseline immediately before exchange.
// The caller must retain the guard until the returned publisher completes.
func (g *SnapshotGenerationGuard) PreparePublication(fork *Applier) (SnapshotEncryptionPublisher, error) {
	p := fork.sealedSnapshot
	if p == nil || g == nil || p.live != g.live {
		return nil, errors.New("snapshot encryption publication requires the sealed candidate's live guard")
	}
	if err := g.live.checkSnapshotBaseline(p.base, p.baseKeys); err != nil {
		return nil, err
	}
	g.storageChanges = snapshotStorageEnvelopeKey(p.base) != snapshotStorageEnvelopeKey(p.next)
	return p.publishLocked, nil
}

func snapshotStorageEnvelopeKey(sc *Sidecar) uint32 {
	if sc == nil || !sc.StorageEnvelopeActive {
		return 0
	}
	return sc.Active.Storage
}

// StorageRuntimeInstalled runs under the storage apply lock, after Pebble
// and the live cache both select the candidate's encryption state.
func (g *SnapshotGenerationGuard) StorageRuntimeInstalled() {
	if g != nil && g.storageLocked {
		g.live.stateCache.storageApplyNeedsRecovery = false
	}
}

// CompletePublication admits writers after the Raft owner publishes the
// selected generation. A late completion cannot reopen a newer exchange.
func (g *SnapshotGenerationGuard) CompletePublication() {
	if g != nil {
		g.live.stateCache.snapshotOwner.CompareAndSwap(g, nil)
	}
}

// The standalone publisher acquires the same locks outside the store locks.
func (p *snapshotPublication) publish(runtime func()) error {
	guard := p.live.LockSnapshotGeneration()
	defer guard.Release()
	return p.publishLocked(runtime)
}

func (p *snapshotPublication) publishLocked(publishRuntime func()) error {
	if publishRuntime == nil {
		return errors.New("received snapshot has no prepared runtime")
	}
	if err := p.live.checkSnapshotBaseline(p.base, p.baseKeys); err != nil {
		return err
	}
	if p.changed {
		// An error can follow rename if the parent directory sync failed.
		// Leave the visible file for recovery and keep registration fenced.
		if err := writeSidecar(p.live.sidecarPath, p.next, p.live.snapshotSidecarSync); err != nil {
			return errors.Wrap(err, "write received snapshot sidecar")
		}
		if p.live.keystore != nil {
			p.live.keystore.snap.Store(p.nextKeys)
		}
		p.live.stateCache.RefreshFromSidecar(p.next)
	}
	publishRuntime()
	return nil
}

func (a *Applier) checkSnapshotBaseline(base *Sidecar, baseKeys *map[uint32]*keyEntry) error {
	live, err := readOptionalSidecar(a.sidecarPath)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(base, live) {
		return errors.New("live encryption sidecar changed during received snapshot replay")
	}
	if a.keystore != nil && a.keystore.snap.Load() != baseKeys {
		return errors.New("live keystore changed during received snapshot replay")
	}
	return nil
}

type snapshotRaftWrapPreparer struct {
	fullNodeID uint64
	epoch      uint16
	prepare    func(uint64, uint32, bool) (func(), error)
}

// WithSnapshotRaftWrapPreparer wires a pure constructor. Only its returned
// closure may mutate the runtime, after durable WAL selection.
func WithSnapshotRaftWrapPreparer(fullNodeID uint64, epoch uint16, prepare func(uint64, uint32, bool) (func(), error)) ApplierOption {
	return func(a *Applier) { a.snapshotRaftWrap = &snapshotRaftWrapPreparer{fullNodeID, epoch, prepare} }
}

// PrepareSnapshotRaftWrap uses the replayed sidecar and cipher, and the
// selected generation's writer rows. No reader escapes preflight.
func (a *Applier) PrepareSnapshotRaftWrap(candidate *Applier, selected WriterRegistryReader) (func(), error) {
	if candidate.snapshotCandidateSidecar == nil {
		return nil, nil
	}
	sc := *candidate.snapshotCandidateSidecar
	registeredStorage, err := a.snapshotStorageWriter(sc, selected)
	if err != nil {
		return nil, err
	}
	publishWrap, err := a.prepareCandidateRaftWriter(candidate, sc, selected)
	if err != nil || !a.snapshotRegistrationAuthority {
		return nil, err
	}
	return func() {
		a.stateCache.publishSnapshotRegistration(registeredStorage)
		if publishWrap != nil {
			publishWrap()
		} else if invalidate := a.invalidateSnapshotRaftRegistration; invalidate != nil {
			// No active wrap to publish. Discard observations from the fenced interval.
			invalidate()
		}
	}, nil
}

func (a *Applier) snapshotStorageWriter(sc *Sidecar, selected WriterRegistryReader) (uint32, error) {
	if !a.snapshotRegistrationAuthority || sc == nil || sc.Active.Storage == 0 || a.snapshotRaftWrap == nil {
		return 0, nil
	}
	registered, err := WriterRegisteredAtEpoch(selected, sc.Active.Storage, a.snapshotRaftWrap.fullNodeID, a.localEpoch)
	if err != nil || !registered {
		return 0, errors.Wrap(err, "prepare snapshot storage writer")
	}
	return sc.Active.Storage, nil
}

func (a *Applier) prepareCandidateRaftWriter(candidate *Applier, sc *Sidecar, selected WriterRegistryReader) (func(), error) {
	if sc == nil || sc.RaftEnvelopeCutoverIndex == 0 {
		return nil, nil
	}
	if !candidate.keystore.Has(sc.Active.Raft) {
		return nil, errors.Wrapf(ErrUnknownKeyID, "snapshot active raft DEK %d", sc.Active.Raft)
	}
	w := a.snapshotRaftWrap
	if !a.snapshotRegistrationAuthority || (w == nil && a.raftCutoverWrapInstaller == nil) {
		return nil, nil
	}
	if w == nil || w.prepare == nil {
		return nil, errors.New("applier: received snapshot requires a selected-registry wrap preparer")
	}
	return w.prepareSelected(sc, selected)
}

func (w *snapshotRaftWrapPreparer) prepareSelected(sc *Sidecar, selected WriterRegistryReader) (func(), error) {
	registered, err := WriterRegisteredAtEpoch(selected, sc.Active.Raft, w.fullNodeID, w.epoch)
	if err != nil {
		return nil, err
	}
	publish, err := w.prepare(sc.RaftEnvelopeCutoverIndex, sc.Active.Raft, registered)
	if err != nil {
		return nil, errors.Wrap(err, "prepare received snapshot raft wrapper")
	}
	if publish == nil {
		return nil, errors.New("received snapshot raft wrapper has no publisher")
	}
	return publish, nil
}

func (a *Applier) SnapshotCandidateCipher() (*Cipher, error) {
	if !a.bootstrapAndRotationConfigured() {
		return nil, nil
	}
	return NewCipher(a.keystore)
}

// SnapshotCandidateCutover returns the candidate's current Raft cutover.
func (a *Applier) SnapshotCandidateCutover() uint64 {
	if cutover := a.stateCache.raftEnvelopeCutover.Load(); cutover != 0 {
		return cutover
	}
	return ^uint64(0)
}
