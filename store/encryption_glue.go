package store

import (
	"encoding/binary"
	"sync"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/golang/snappy"
)

// ErrUnsupportedStoreForWriterRegistry is returned by
// WriterRegistryFor when the supplied MVCCStore is not backed by
// the in-tree Pebble implementation. Test fakes and alternate
// backends are detected at construction time so the failure mode
// is "binary refuses to start" rather than "FSM apply panics
// inside Raft loop".
var ErrUnsupportedStoreForWriterRegistry = errors.New("store: WriterRegistryFor requires a Pebble-backed MVCCStore")

// pebbleWriterRegistry adapts the Pebble-backed MVCCStore to the
// encryption.WriterRegistryStore interface used by the §6.3
// EncryptionApplier. The §4.1 writer-registry rows live under the
// `!encryption|writers|...` Pebble prefix — outside the MVCC
// namespace — so reads and writes bypass the MVCC layer entirely
// and hit the underlying *pebble.DB directly.
//
// Both Get and Set hold dbMu for read (RLock) only: the apply
// path that calls into the Applier is already serialised by
// kv/fsm.go's applyMu, so the registry row read-modify-write is
// safe without an exclusive Pebble-level lock. dbMu's RLock is
// the minimum required to protect against the Pebble DB pointer
// being swapped during snapshot restore.
//
// Set uses pebble.Sync so the row is durable before the FSM apply
// returns — without that, a crash between the FSM dispatch
// returning success and Pebble flushing the WAL would leave the
// Raft log claiming the entry applied but the registry row
// missing on the next restart. That would violate §4.1 case 2's
// monotonic-epoch invariant.
type pebbleWriterRegistry struct {
	s *pebbleStore
}

// GetRegistryRow looks up the value at key under the
// `!encryption|writers|...` namespace. A missing row returns
// (nil, false, nil) — NOT an error. Any other Pebble error
// (corruption, I/O fault) returns (nil, false, err) so the
// applier halts apply rather than silently treating the row as
// missing.
func (p *pebbleWriterRegistry) GetRegistryRow(key []byte) ([]byte, bool, error) {
	if err := p.s.lockOpenDB(); err != nil {
		return nil, false, err
	}
	defer p.s.dbMu.RUnlock()
	if err := p.s.requireOpenDBLocked(); err != nil {
		return nil, false, err
	}
	val, closer, err := p.s.db.Get(p.s.keys.meta(key))
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, false, nil
		}
		return nil, false, errors.Wrap(err, "pebble: get writer registry row")
	}
	out := make([]byte, len(val))
	copy(out, val)
	if cerr := closer.Close(); cerr != nil {
		return nil, false, errors.Wrap(cerr, "pebble: close writer registry row reader")
	}
	return out, true, nil
}

// SetRegistryRow durably writes value at key. Idempotent at the
// (key, value) tuple level: writing the same bytes twice is
// observationally identical to writing them once. pebble.Sync
// blocks until the WAL is flushed to disk so the row survives a
// crash that lands after the FSM apply returns.
func (p *pebbleWriterRegistry) SetRegistryRow(key, value []byte) error {
	if err := p.s.lockOpenDB(); err != nil {
		return err
	}
	defer p.s.dbMu.RUnlock()
	if err := p.s.requireOpenDBLocked(); err != nil {
		return err
	}
	if err := p.s.db.Set(p.s.keys.meta(key), value, pebble.Sync); err != nil {
		return errors.Wrap(err, "pebble: set writer registry row")
	}
	return nil
}

// WriterRegistryFor returns an encryption.WriterRegistryStore
// backed by the Pebble DB underlying the supplied MVCCStore.
// Returns ErrUnsupportedStoreForWriterRegistry if the store is
// not a Pebble-backed MVCCStore — callers should treat this as a
// startup-fatal misconfiguration (the only in-tree non-Pebble
// MVCCStore is the in-memory test fake, which has no encryption
// requirements).
func WriterRegistryFor(s MVCCStore) (encryption.WriterRegistryStore, error) {
	ps, ok := s.(*pebbleStore)
	// A typed-nil (*pebbleStore)(nil) passes the assertion with
	// ok=true but ps==nil; the adapter would then nil-deref on
	// first call. Reject both shapes at construction so the
	// failure mode is "binary refuses to start" rather than
	// "FSM apply panics deep in Raft loop".
	if !ok || ps == nil {
		return nil, errors.WithStack(ErrUnsupportedStoreForWriterRegistry)
	}
	return &pebbleWriterRegistry{s: ps}, nil
}

// ErrEncryptedReadIntegrity wraps encryption.ErrIntegrity for storage-layer
// callers (Get / scan / iterator). Per design §4.1, callers MUST treat this
// as a typed read error and never silently zero the value or skip the row.
//
// Callers can disambiguate it from any other read error with errors.Is.
var ErrEncryptedReadIntegrity = errors.New("store: encrypted value failed integrity check (GCM tag mismatch); refusing to surface plaintext")

// ErrEncryptedReadCompression is returned when an authenticated envelope is
// marked as Snappy-compressed but its decrypted body is not a valid Snappy
// stream. Disk corruption normally fails GCM first; reaching this sentinel
// means a writer produced a malformed authenticated payload, so reads fail
// closed instead of surfacing the compressed bytes as user data.
var ErrEncryptedReadCompression = errors.New("store: authenticated encrypted value contains an invalid Snappy payload")

const minEncryptionCompressionSize = 32

// NonceFactory produces unique 12-byte AES-GCM nonces for the storage
// envelope (§4.1). The factory is responsible for the cluster-wide
// uniqueness invariant across `(node_id, local_epoch, write_count)` —
// the storage layer just calls Next() and uses what comes back.
//
// Stage 7 of the encryption rollout will replace the in-tree
// reference implementation (encryption.DeterministicNonceFactory) with a
// writer-registry-backed factory that guarantees uniqueness across
// voters, learners, and historical replicas. The interface stays
// the same; only the construction changes. Implementations MUST
// NOT return the same nonce twice under the same DEK — AES-GCM
// nonce reuse is catastrophic (see encryption.Cipher doc).
type NonceFactory interface {
	Next() ([encryption.NonceSize]byte, error)
}

// ActiveStorageKeyID reports the currently-active storage DEK
// identifier. The bool is false when no storage DEK is active (i.e.
// the cluster has not run Phase 1 of the §7.1 rollout yet) — in that
// case the storage layer writes cleartext as if no cipher were
// configured. Stage 5/6 wires this from the sidecar's Active.Storage
// slot; Stage 2 takes it as a closure so test code can flip it
// independently.
type ActiveStorageKeyID func() (uint32, bool)

// StorageEnvelopeActive reports whether the §7.1 Phase 1 cutover has
// fired on this node (the Stage 6D-4 sidecar field of the same name,
// surfaced to the storage layer via WithStorageEnvelopeGate). A
// return value of false forces every Put to write cleartext even
// when a cipher + active DEK are wired; true allows the existing
// activeStorageKeyID-driven envelope emit to proceed.
//
// The contract intentionally separates "encryption is provisioned"
// (ActiveStorageKeyID has a DEK to use) from "encryption is
// activated for new writes" (the cutover has fired). The two
// signals diverge during the §7.1 Phase 0 → Phase 1 window: every
// node in the cluster has the DEK installed, but the cluster has
// not yet quiesced the cutover Raft entry that flips the bit on
// every replica simultaneously.
//
// Reads ignore this gate — once an on-disk version's
// encryption_state bit is 0b01, the read path always invokes the
// cipher to unwrap regardless of the gate's current value. A
// cluster that flipped from active back to inactive (not a path
// the design supports) would still decrypt old envelopes correctly.
type StorageEnvelopeActive func() bool

// StorageEnvelopeV2Active reports whether every current voter and learner can
// read V2 storage envelopes. When wired and false, encrypted writes remain V1
// and uncompressed so a rolling-upgrade peer can still read snapshots.
type StorageEnvelopeV2Active func() bool

// StorageRegistered reports whether this process load's §4.1 writer
// registration has committed for the currently-active storage DEK
// (Stage 7a-2). It gates only the DIRECT write path: when it returns
// false while the envelope would otherwise encrypt, encryptForKey
// refuses to emit a nonce and returns ErrWriterNotRegistered so the
// self-originated caller (catalog bootstrap Save, admin snapshot,
// migration) retries until registration lands rather than emitting an
// envelope ahead of its writer-registry row.
//
// The FSM-apply path never consults it — see WithStorageRegistrationGate.
type StorageRegistered func() bool

// ErrWriterNotRegistered is returned by the direct write path when the
// §7.1 storage envelope is active but this process load has not yet
// confirmed its §4.1 writer registration for the active storage DEK
// (Stage 7a-2). It is a transient, retryable condition: the caller
// should retry once registration commits (the barrier closes). Callers
// disambiguate it with errors.Is so a fail-closed pre-registration
// write is never mistaken for a permanent storage fault.
var ErrWriterNotRegistered = errors.New("store: storage envelope active but writer not yet registered; refusing to emit nonce before registration")

// WithEncryption configures the pebble-backed store to wrap every
// committed value in the §4.1 storage envelope.
//
// All three arguments must be non-nil. activeKeyID is called on
// every Put — when it returns ok=false the store writes cleartext
// (encryption_state = 0b00) even though a cipher is wired, matching
// the §7.1 Phase 0 / Phase 1 split where capability is provisioned
// before activation. Reads that observe encryption_state = 0b01
// always go through the cipher regardless of activeKeyID, so a
// cluster mid-cutover stays readable.
//
// Calling WithEncryption with any nil argument is a no-op (the
// store stays in legacy cleartext-only mode). This keeps the
// option backwards-compatible with every existing NewPebbleStore
// caller and keeps the Stage 2 wiring trivially reversible.
// EncryptionObserver receives the design-doc §9.2 encryption
// telemetry from the storage envelope path. monitoring.EncryptionMetrics
// implements it; the store declares its own interface so the store
// package does not depend on monitoring.
//
// Implementations MUST be safe for concurrent use and MUST NOT block:
// both methods are called with storage write/read latency on the line.
type EncryptionObserver interface {
	// ObserveEncryptionDecryptFailure reports one envelope that
	// failed to decode or authenticate. reason is one of the
	// encryption.DecryptFailureReason* constants.
	ObserveEncryptionDecryptFailure(reason string)
	// ObserveEncryptionWrite reports one emitted envelope: the DEK
	// it was sealed under, the plaintext size, and the size of the
	// bytes actually stored.
	ObserveEncryptionWrite(keyID uint32, plaintextBytes, payloadBytes int)
}

// WithEncryptionObserver wires the §9.2 metrics observer. Optional:
// a store without one behaves identically, minus the telemetry.
func WithEncryptionObserver(obs EncryptionObserver) PebbleStoreOption {
	return func(s *pebbleStore) {
		if obs == nil {
			return
		}
		s.encryptionObserver = obs
	}
}

func WithEncryption(cipher *encryption.Cipher, nf NonceFactory, activeKeyID ActiveStorageKeyID) PebbleStoreOption {
	return func(s *pebbleStore) {
		if cipher == nil || nf == nil || activeKeyID == nil {
			return
		}
		s.cipher = cipher
		s.nonceFactory = nf
		s.activeStorageKeyID = activeKeyID
	}
}

// WithRecoveryDecryption allows a private snapshot decoder to read encrypted
// rows before the process obtains a write epoch.
func WithRecoveryDecryption(cipher *encryption.Cipher) PebbleStoreOption {
	return func(s *pebbleStore) { s.cipher = cipher }
}

// WithStorageEnvelopeGate wires the Stage 6D-5 §6.2 cutover gate
// in front of the existing envelope-emit path. After this option,
// encryptForKey writes cleartext when active() returns false even
// if a cipher and active DEK are present — exactly the §7.1
// Phase 0 / Phase 1 split described in the parent encryption
// design doc.
//
// Passing nil is a no-op: the store stays in the pre-6D-5
// "encrypt whenever activeKeyID returns a DEK" posture used by
// existing test fixtures and by production deployments that have
// not yet run the EnableStorageEnvelope RPC (lands in 6D-6).
// Operators must thread this option in alongside WithEncryption
// to actually opt into the cutover semantics.
//
// The gate is consulted on every Put. Reads never consult it —
// on-disk versions with `encryption_state == 0b01` always go
// through the cipher regardless of the gate, so a cluster mid-
// cutover (some versions cleartext, others encrypted) stays
// readable.
func WithStorageEnvelopeGate(active StorageEnvelopeActive) PebbleStoreOption {
	return func(s *pebbleStore) {
		if active == nil {
			return
		}
		s.storageEnvelopeActive = active
	}
}

// WithStorageEnvelopeV2Gate prevents V2 writes until the cluster-wide
// capability fan-out has observed support from every voter and learner.
// Reads always accept both V1 and V2. A nil gate preserves the standalone
// and test-fixture behavior from before capability negotiation was wired.
func WithStorageEnvelopeV2Gate(active StorageEnvelopeV2Active) PebbleStoreOption {
	return func(s *pebbleStore) {
		if active == nil {
			return
		}
		s.storageEnvelopeV2Active = active
	}
}

// WithStorageRegistrationGate wires the Stage 7a-2 §4.1 registration
// gate in front of the envelope-emit path on the DIRECT write path
// only. After this option, when the envelope would encrypt
// (cipher + active DEK + StorageEnvelopeActive all true) but
// registered() reports false, the direct path (PutAt / ExpireAt /
// ApplyMutations) returns ErrWriterNotRegistered instead of emitting a
// nonce. The FSM-apply path (ApplyMutationsRaft) passes
// gateRegistration=false into encryptForKey and is never gated — see
// design §1: replicated apply must stay deterministic and may run
// before this node's own registration entry commits, so fail-closing
// it would halt the apply loop (and deadlock a node whose storage
// entry is ordered before its registration entry).
//
// Passing nil is a no-op: the store keeps the pre-7a-2 posture where
// the direct path emits envelopes as soon as the cutover gate is open,
// used by existing fixtures and by deployments that have not wired the
// writer registry. Operators thread cache.Registered in via main.go.
func WithStorageRegistrationGate(registered StorageRegistered) PebbleStoreOption {
	return func(s *pebbleStore) {
		if registered == nil {
			return
		}
		s.storageRegistered = registered
	}
}

// WithSnapshotWriteFence shares direct-write admission with the authoritative
// encryption applier. Every group retains admission through its Pebble commit.
func WithSnapshotWriteFence(cache *encryption.StateCache) PebbleStoreOption {
	return func(s *pebbleStore) { s.snapshotWriteCache = cache }
}

// A writer holds applyMu across encoding, staging, and commit. Pin the
// process-wide storage decision at the first value encoding in that
// transaction, including metadata encodings and indexed multi-request batches.
// Private snapshot candidates have their own crypto state and no shared fence.
type pebbleApplyMutex struct {
	sync.Mutex
	pinned *encryption.StateCache
}

func (m *pebbleApplyMutex) pinStorage(cache *encryption.StateCache) error {
	if cache == nil || m.pinned != nil {
		return nil
	}
	if err := cache.BeginStorageApply(); err != nil {
		return errors.WithStack(err)
	}
	m.pinned = cache
	return nil
}

func (m *pebbleApplyMutex) Unlock() {
	if m.pinned != nil {
		m.pinned.EndStorageApply()
		m.pinned = nil
	}
	m.Mutex.Unlock()
}

// Take snapshot admission after the store locks, matching ExchangeSnapshot.
// Keep it across the envelope decision, nonce allocation and Pebble commit.
func (s *pebbleStore) lockWriteDB(cache *encryption.StateCache) error {
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	if !cache.BeginSnapshotWrite() {
		s.dbMu.RUnlock()
		return errors.WithStack(ErrWriterNotRegistered)
	}
	return nil
}

func (s *pebbleStore) unlockWriteDB(cache *encryption.StateCache) {
	cache.EndSnapshotWrite()
	s.dbMu.RUnlock()
}

func (s *pebbleStore) directSnapshotWriteCache(direct bool) *encryption.StateCache {
	if direct {
		return s.snapshotWriteCache
	}
	return nil
}

// resolveEnvelopeEmit folds the cipher-wired / active-DEK / §6.2
// cutover-gate checks and the Stage 7a-2 §4.1 registration gate into a
// single decision for encryptForKey. It returns (keyID, true, nil) when
// the value should be wrapped, (0, false, nil) when it should pass
// through cleartext, and (0, false, ErrWriterNotRegistered) when the
// direct path would encrypt but this load's writer registration has not
// yet committed.
//
// The cutover gate (storageEnvelopeActive) stays unconsulted when not
// wired so pre-6D-6 fixtures keep working; the registration gate
// (storageRegistered) likewise no-ops when not wired, preserving the
// pre-7a-2 posture. gateRegistration is false on the FSM-apply path so
// replicated apply is never blocked (design §1).
func (s *pebbleStore) resolveEnvelopeEmit(gateRegistration bool) (keyID uint32, encrypt bool, err error) {
	if s.cipher == nil || s.activeStorageKeyID == nil {
		if s.snapshotTailCandidate && s.storageEnvelopeActive != nil && s.storageEnvelopeActive() {
			return 0, false, errors.New("received snapshot tail enabled storage encryption without a storage cipher")
		}
		return 0, false, nil
	}
	id, ok := s.activeStorageKeyID()
	if !ok {
		return 0, false, nil
	}
	// Stage 6D-5 §6.2 cutover gate. When the gate is wired AND reports
	// false (`sidecar.StorageEnvelopeActive == false`), fall through to
	// cleartext even though a DEK is active. This is the only
	// correctness-critical site for the §7.1 Phase 0 → Phase 1 split: a
	// pre-cutover Put that emitted an envelope would advance the
	// writer-registry nonce counter before every replica had agreed the
	// cutover applied, opening the cross-replica nonce-divergence race
	// the §6.4 atomicity contract is built to close.
	if s.storageEnvelopeActive != nil && !s.storageEnvelopeActive() {
		return 0, false, nil
	}
	// Stage 7a-2 §4.1 registration gate. Reaching here means we WILL
	// emit an envelope (cipher + active DEK + cutover all confirmed). On
	// the direct path, refuse to emit the nonce until this load's writer
	// registration has committed — otherwise a self-originated write
	// (catalog bootstrap Save) could advance the nonce counter before the
	// writer-registry row exists, the exact pre-registration emission
	// 7a-2 closes. The FSM-apply path passes gateRegistration=false and
	// is never blocked here (design §1).
	if s.missingEnvelopeRegistration(gateRegistration) {
		return 0, false, errors.WithStack(ErrWriterNotRegistered)
	}
	return id, true, nil
}

func (s *pebbleStore) missingEnvelopeRegistration(gateRegistration bool) bool {
	return gateRegistration && s.storageRegistered != nil && !s.storageRegistered()
}

// encryptForKey wraps plaintext in the §4.1 storage envelope when an
// encryption key is active for the storage purpose. Returns
// (plaintext, encStateCleartext, nil) when encryption is disabled or
// no DEK is currently active so the cipher=nil fast path stays a
// single branch.
//
// AAD binds the ciphertext to:
//
//   - the envelope header (envelope_version, flag, key_id),
//   - the encoded Pebble key (defeats cut-and-paste / version
//     substitution per §4.1 case 2/3),
//   - the on-disk value-header bytes (tombstone bit,
//     encryption_state, expireAt). Without binding the value-header,
//     a disk attacker could flip the tombstone bit or lower expireAt
//     to force GetAt/scan into a silent ErrKeyNotFound/expired
//     branch BEFORE any AEAD verification runs.
//
// The expireAt argument is the value the caller will write into the
// resulting storage entry; tombstone is hard-coded false because the
// encrypt path is never invoked for tombstone writes (deletes carry
// no plaintext and are emitted as cleartext by the store
// already).
//
// gateRegistration selects the Stage 7a-2 §4.1 registration enforcement
// (design §1): true on the DIRECT write path (PutAt / ExpireAt /
// ApplyMutations), where a self-originated encrypted write must not
// emit a nonce before this load's writer registration commits; false
// on the FSM-apply path (ApplyMutationsRaft), which must stay
// deterministic and may legitimately encrypt during the pre-registration
// window. When true and the registration gate is wired and reports
// false, returns ErrWriterNotRegistered without emitting a nonce.
//
// The encrypt-vs-cleartext decision (and the registration gate) lives
// in resolveEnvelopeEmit so this function stays within the cyclop
// budget.
func (s *pebbleStore) encryptForKey(pebbleKey, plaintext []byte, expireAt uint64, gateRegistration bool) ([]byte, byte, error) {
	return s.encryptVersionForKey(pebbleKey, plaintext, expireAt, gateRegistration, false, 0)
}

func (s *pebbleStore) encryptVersionForKey(pebbleKey, plaintext []byte, expireAt uint64, gateRegistration, tombstone bool, adoptionEpoch uint64) ([]byte, byte, error) {
	value, state, err := s.sealVersionForKey(pebbleKey, plaintext, expireAt, gateRegistration, tombstone, adoptionEpoch)
	if err == nil && state == encStateEncrypted {
		value = value[versionValueHeaderSize(adoptionEpoch):]
	}
	return value, state, err
}

func (s *pebbleStore) encodeBatchPut(key []byte, mut *KVPairMutation, gateRegistration bool) ([]byte, error) {
	value, state, err := s.sealVersionForKey(key, mut.Value, mut.ExpireAt, gateRegistration, false, 0)
	if err != nil {
		return nil, err
	}
	if state == encStateCleartext {
		return encodeValue(value, false, mut.ExpireAt, state), nil
	}
	return value, nil
}

// Encrypted values include the authenticated version header. With encryption
// disabled, retain the original plaintext slice until the caller encodes it.
func (s *pebbleStore) sealVersionForKey(pebbleKey, plaintext []byte, expireAt uint64, gateRegistration, tombstone bool, adoptionEpoch uint64) ([]byte, byte, error) {
	if err := s.applyMu.pinStorage(s.snapshotWriteCache); err != nil {
		return nil, 0, err
	}
	payload, state, err := s.sealValueForKey(pebbleKey, plaintext, expireAt, gateRegistration, tombstone, adoptionEpoch)
	return payload, state, s.snapshotTailEncryptionError(err)
}

func (s *pebbleStore) snapshotTailEncryptionError(err error) error {
	if s.snapshotTailCandidate && err != nil {
		return errors.WithStack(errors.Mark(err, encryption.ErrEncryptionApply))
	}
	return err
}

func (s *pebbleStore) sealValueForKey(pebbleKey, plaintext []byte, expireAt uint64, gateRegistration, tombstone bool, adoptionEpoch uint64) ([]byte, byte, error) {
	keyID, encrypt, err := s.resolveEnvelopeEmit(gateRegistration)
	if err != nil {
		return nil, 0, err
	}
	if !encrypt {
		return plaintext, encStateCleartext, nil
	}
	keyID, nonceArr, err := s.envelopeWriteNonce(keyID)
	if err != nil {
		return nil, 0, errors.Wrap(err, "store: nonce factory")
	}
	payload, envelopeFlag := plaintext, byte(0)
	if s.storageEnvelopeV2Active == nil || s.storageEnvelopeV2Active() {
		payload, envelopeFlag = compressForEncryption(plaintext)
	}
	envelopeVersion := encryption.EnvelopeVersionV1
	if envelopeFlag&encryption.FlagCompressed != 0 {
		envelopeVersion = encryption.EnvelopeVersionV2
	}
	var hdr [maxValueHeaderSize]byte
	headerSize := writeVersionHeaderBytes(hdr[:], tombstone, expireAt, encStateEncrypted, adoptionEpoch)
	aad := buildStorageAAD(envelopeVersion, envelopeFlag, keyID, hdr[:headerSize], pebbleKey)
	env := encryption.Envelope{
		Version: envelopeVersion,
		Flag:    envelopeFlag,
		KeyID:   keyID,
		Nonce:   nonceArr,
	}
	encoded, err := s.cipher.SealEnvelope(env, hdr[:headerSize], payload, aad)
	if err != nil {
		return nil, 0, errors.Wrap(err, "store: encrypt value")
	}
	if s.encryptionObserver != nil {
		// Reported against the caller's plaintext, not the
		// post-compression payload, so the histogram shows the
		// overhead the caller actually paid for this value.
		s.encryptionObserver.ObserveEncryptionWrite(keyID, len(plaintext), len(encoded)-headerSize)
	}
	return encoded, encStateEncrypted, nil
}

func (s *pebbleStore) envelopeWriteNonce(keyID uint32) (uint32, [encryption.NonceSize]byte, error) {
	if s.snapshotTailCandidate {
		return s.snapshotTailWriteNonce(keyID)
	}
	nonce, err := s.nonceFactory.Next()
	return keyID, nonce, errors.WithStack(err)
}

// decryptForKey is the read-side counterpart of encryptForKey.
// encState=cleartext returns the body verbatim after the
// envelope-rebadge guard below; encState=encrypted decodes the
// envelope, reconstructs the AAD over (header + value-header +
// pebble key), and unwraps via the cipher.
//
// A GCM tag mismatch surfaces as ErrEncryptedReadIntegrity. Callers
// MUST NOT silently translate this into "key not found" or "empty
// value" because that would let a disk attacker who flipped a tag
// bit (or any AAD-bound header field) silently corrupt reads.
//
// Reserved encryption_state values are rejected upstream in
// decodeValue, so this function only sees the two valid states.
//
// sv is the storedValue freshly decoded from the on-disk bytes; its
// Tombstone, ExpireAt, and EncState are reproduced into the AAD so
// any flip on disk fails GCM verification. Callers MUST run
// tombstone / expireAt visibility checks AFTER decrypt succeeds —
// the values they observe pre-decrypt are not yet authenticated.
func (s *pebbleStore) decryptForKey(pebbleKey []byte, sv storedValue, body []byte) ([]byte, error) {
	return s.decryptForKeyMode(pebbleKey, sv, body, true)
}

// authenticateForKey authenticates the envelope and value header without
// expanding compressed plaintext. Visibility-only callers use this before
// branching on tombstone or expiry fields.
func (s *pebbleStore) authenticateForKey(pebbleKey []byte, sv storedValue, body []byte) error {
	_, err := s.decryptForKeyMode(pebbleKey, sv, body, false)
	return err
}

func (s *pebbleStore) decryptForKeyMode(pebbleKey []byte, sv storedValue, body []byte, decompress bool) ([]byte, error) {
	plain, flag, err := s.decryptAuthenticatedForKey(pebbleKey, sv, body)
	if err != nil {
		return nil, err
	}
	if !decompress {
		return plain, nil
	}
	return finishAuthenticatedValue(plain, flag)
}

// decryptAuthenticatedForKey performs the envelope decode and GCM open and
// returns plaintext that is still compressed when the envelope carries the
// compression flag, along with that flag.
//
// Splitting the expansion out lets a caller run the tombstone / expireAt
// visibility checks on authenticated header bytes and then skip
// finishAuthenticatedValue entirely for a version it is going to discard. The
// AAD still covers the value header, so the security property that motivates
// decrypting before branching is unchanged; only the decompression moves.
func (s *pebbleStore) decryptAuthenticatedForKey(pebbleKey []byte, sv storedValue, body []byte) (_ []byte, _ byte, retErr error) {
	if s.snapshotTailCandidate {
		defer func() { retErr = s.snapshotTailEncryptionError(retErr) }()
	}
	if sv.EncState == encStateCleartext {
		if err := s.rejectRebadgedEnvelope(pebbleKey, sv, body); err != nil {
			return nil, 0, err
		}
		return body, 0, nil
	}
	if s.cipher == nil {
		return nil, 0, errors.New("store: encrypted value present but no cipher configured")
	}
	env, err := encryption.DecodeEnvelope(body)
	if err != nil {
		s.observeDecryptFailure(err)
		return nil, 0, errors.Wrap(err, "store: decode envelope")
	}
	var hdr [maxValueHeaderSize]byte
	headerSize := writeVersionHeaderBytes(hdr[:], sv.Tombstone, sv.ExpireAt, sv.EncState, sv.AdoptionEpoch)
	aad := buildStorageAAD(env.Version, env.Flag, env.KeyID, hdr[:headerSize], pebbleKey)
	plain, err := s.cipher.Decrypt(env.Body, aad, env.KeyID, env.Nonce[:])
	if err != nil {
		s.observeDecryptFailure(err)
		if errors.Is(err, encryption.ErrIntegrity) {
			return nil, 0, errors.Wrap(
				errors.WithSecondaryError(ErrEncryptedReadIntegrity, err),
				"store: decrypt value")
		}
		return nil, 0, errors.Wrap(err, "store: decrypt value")
	}
	return plain, env.Flag, nil
}

// observeDecryptFailure classifies err into its §9.2 reason label and
// counts it. Kept as one helper so every decrypt-path failure is
// classified by the same mapping — the read path has two distinct
// failure points (envelope decode, GCM open) and classifying them
// separately is how the reason set drifts apart.
func (s *pebbleStore) observeDecryptFailure(err error) {
	if s.encryptionObserver == nil {
		return
	}
	reason, ok := encryption.DecryptFailureReason(err)
	if !ok {
		return
	}
	s.encryptionObserver.ObserveEncryptionDecryptFailure(reason)
}

// finishAuthenticatedValue expands an authenticated plaintext and normalizes
// the empty case. Only call it for a version that is actually being returned.
func finishAuthenticatedValue(plain []byte, flag byte) ([]byte, error) {
	plain, err := decompressAuthenticatedValue(plain, flag)
	if err != nil {
		return nil, err
	}
	// AES-GCM Open returns a nil dst slice for an empty plaintext;
	// upstream callers (notably ExistsAt) distinguish "key absent"
	// from "key present with empty value" via val != nil. Normalize
	// to a non-nil zero-length slice so an empty stored value
	// continues to satisfy ExistsAt → true.
	if plain == nil {
		plain = []byte{}
	}
	return plain, nil
}

// decompressAuthenticatedValue inspects the Snappy length prefix before any
// output allocation. Callers must authenticate the envelope before reaching
// this helper; the compressed bytes are otherwise attacker-controlled.
func decompressAuthenticatedValue(plain []byte, flag byte) ([]byte, error) {
	if flag&encryption.FlagCompressed == 0 {
		return plain, nil
	}
	decodedLen, err := snappy.DecodedLen(plain)
	if err != nil {
		return nil, errors.Wrap(
			errors.WithSecondaryError(ErrEncryptedReadCompression, err),
			"store: inspect compressed encrypted value")
	}
	if decodedLen > maxSnapshotValueSize {
		return nil, errors.Wrapf(
			ErrEncryptedReadCompression,
			"store: compressed encrypted value expands to %d bytes, maximum is %d",
			decodedLen,
			maxSnapshotValueSize)
	}
	decoded, err := snappy.Decode(nil, plain)
	if err != nil {
		return nil, errors.Wrap(
			errors.WithSecondaryError(ErrEncryptedReadCompression, err),
			"store: decompress encrypted value")
	}
	return decoded, nil
}

// compressForEncryption applies §6.4's compress-then-encrypt policy. Snappy
// output is used only when it is strictly smaller than the original bytes;
// already-compressed and small payloads stay uncompressed so encryption never
// increases CPU and storage cost for a larger intermediate representation.
func compressForEncryption(plaintext []byte) ([]byte, byte) {
	if len(plaintext) < minEncryptionCompressionSize {
		return plaintext, 0
	}
	compressed := snappy.Encode(nil, plaintext)
	if len(compressed) >= len(plaintext) {
		return plaintext, 0
	}
	return compressed, encryption.FlagCompressed
}

// rejectRebadgedEnvelope is the cleartext-branch guard for the §4.1
// encryption-state rebadge attack. The on-disk encryption_state bit
// is not itself authenticated, so a disk attacker who flips it from
// 0b01 to 0b00 leaves the original envelope bytes in place and tells
// the read path to skip decryption. Without a guard the caller
// would silently receive raw envelope bytes as "plaintext".
//
// The guard runs an AEAD trial decrypt under each loaded DEK:
// reconstruct the AAD that the encrypt path would have produced, then
// call cipher.Decrypt over the body's ciphertext+tag region. If the
// GCM tag verifies the bytes are unambiguously a real envelope —
// only the DEK holder can produce a tag that survives this check, so
// legitimate cleartext has a 2⁻¹²⁸ false-positive probability. On
// any other outcome (parse failure, unknown key, tag mismatch) the
// row is treated as legitimate cleartext.
//
// AAD reconstruction substitutes the values the encrypt path always
// uses, instead of trusting the on-disk header bytes the attacker
// could have flipped:
//
//   - version/flag = V1/uncompressed or V2/Snappy-compressed (the two
//     combinations emitted by the encrypt path; trusting on-disk would
//     let corrupted format bytes bypass the trial)
//   - tombstone = false for legacy headers; false/true for adopted headers,
//     which can carry an authenticated empty tombstone body
//
// The remaining AAD inputs come from disk and we enumerate plausible
// candidates:
//
//   - key_id: every loaded DEK (the attacker can rewrite the on-disk
//     byte, so we substitute candidates rather than trust env.KeyID)
//   - expireAt: {on-disk value, 0} (covers both no-flip and the
//     common "no-TTL write whose expireAt was rewritten by the
//     attacker" case)
//   - adoption epoch: the on-disk tag, including the shifted body prefix if
//     the adoption flag was cleared
//
// The body is sliced at fixed offsets rather than going through
// DecodeEnvelope so a corrupted version or flag byte cannot force
// the parse to fail and short-circuit the guard.
//
// Residual gap. The encryption_state bit cannot itself be AAD-bound
// because the AAD reconstruction depends on it for dispatch. An
// attacker who flips encState=0b01→0b00 and ALSO corrupts a byte the
// trial cannot reproduce from canonical inputs — specifically
// body[HeaderSize:] (ciphertext / tag) or expireAt when the original
// was a non-zero value the attacker also rewrote, or a rewritten adoption
// epoch combined with a cleartext relabel — falls through to
// the cleartext branch. The user receives garbage bytes (NOT the
// original plaintext: the attacker does not hold the DEK), so the
// gap is in integrity observability, not confidentiality. Stage 8
// closes this by moving encryption_state into authenticated MVCC
// metadata.
//
// No-op when the store has no cipher wired (legacy single-mode
// deployments have no rebadge attack surface) or when the body is
// too short to be an envelope.
func (s *pebbleStore) rejectRebadgedEnvelope(pebbleKey []byte, sv storedValue, body []byte) error {
	if s.cipher == nil {
		return nil
	}
	if err := s.rejectRebadgedEnvelopeBody(pebbleKey, sv, body); err != nil {
		return err
	}
	// Clearing the adoption flag moves its eight authenticated bytes into the
	// apparent body. Try the original framing as well; otherwise a combined
	// adoption/encryption relabel could turn an integrity failure into absence.
	if sv.AdoptionEpoch == 0 && len(body) >= timestampSize+encryption.EnvelopeOverhead {
		sv.AdoptionEpoch = binary.LittleEndian.Uint64(body)
		if sv.AdoptionEpoch != 0 {
			return s.rejectRebadgedEnvelopeBody(pebbleKey, sv, body[timestampSize:])
		}
	}
	return nil
}

func (s *pebbleStore) rejectRebadgedEnvelopeBody(pebbleKey []byte, sv storedValue, body []byte) error {
	if len(body) < encryption.EnvelopeOverhead {
		return nil
	}
	nonce := body[encryption.HeaderAADSize:encryption.HeaderSize]
	ct := body[encryption.HeaderSize:]
	candidateExpireAts := []uint64{sv.ExpireAt}
	if sv.ExpireAt != 0 {
		candidateExpireAts = append(candidateExpireAts, 0)
	}
	for _, kid := range s.cipher.LoadedKeyIDs() {
		for _, candidateExpire := range candidateExpireAts {
			for _, tombstone := range rebadgedEnvelopeTombstones(sv.AdoptionEpoch) {
				for _, candidate := range []struct {
					version byte
					flag    byte
				}{
					{version: encryption.EnvelopeVersionV1},
					{version: encryption.EnvelopeVersionV2, flag: encryption.FlagCompressed},
				} {
					var hdr [maxValueHeaderSize]byte
					headerSize := writeVersionHeaderBytes(hdr[:], tombstone, candidateExpire, encStateEncrypted, sv.AdoptionEpoch)
					aad := buildStorageAAD(candidate.version, candidate.flag, kid, hdr[:headerSize], pebbleKey)
					// Deliberately NOT reported to
					// encryptionObserver: this loop trial-decrypts
					// against every loaded DEK, and a tag mismatch
					// is the EXPECTED result for genuine cleartext.
					// Counting it would increment the paging-grade
					// §9.2 decrypt_failures counter on essentially
					// every cleartext read.
					if _, err := s.cipher.Decrypt(ct, aad, kid, nonce); err == nil {
						return errors.Wrap(ErrEncryptedReadIntegrity,
							"store: cleartext-labelled value verifies as a relabeled envelope under a loaded DEK")
					}
				}
			}
		}
	}
	// No (DEK, candidate-expireAt) combination tag-matches. The body
	// is legitimate cleartext, an envelope under a retired DEK, or
	// fell into the documented residual gap above.
	return nil
}

func rebadgedEnvelopeTombstones(epoch uint64) []bool {
	if epoch == 0 {
		return []bool{false}
	}
	return []bool{false, true}
}

// buildStorageAAD composes the §4.1 storage-envelope AAD with a
// single allocation. Layout:
//
//	envelope_version ‖ flag ‖ key_id ‖ value_header(9B or 17B) ‖ pebble_key
//
// Pre-sizing avoids re-allocation across the two appends below
// (AppendHeaderAADBytes + the value-header / pebble-key append).
// The value-header inclusion is what binds tombstone, encryption_state,
// and expireAt into the AAD so an on-disk flip of those fields fails
// GCM verification on read.
func buildStorageAAD(version, flag byte, keyID uint32, header, pebbleKey []byte) []byte {
	aad := make([]byte, 0, encryption.HeaderAADSize+len(header)+len(pebbleKey))
	aad = encryption.AppendHeaderAADBytes(aad, version, flag, keyID)
	aad = append(aad, header...)
	aad = append(aad, pebbleKey...)
	return aad
}
