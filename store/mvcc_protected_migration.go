package store

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const mvccProtectedMigrationProofFile = "ELASTICKV-MVCC-PROTECTED-MIGRATION"
const maxMVCCProtectedMigrationProof = 64 << 10

var errProtectedMVCCProofAbsent = errors.New("protected MVCC proof is absent")

type ProtectedMVCCMigrationScope struct {
	Identity         raftbootstrap.Identity
	Replica          uint64
	SignerPin        raftbootstrap.Digest
	BaselineManifest raftbootstrap.Digest
	BaselineData     raftbootstrap.Digest
	BaselineCommit   uint64
}

type protectedMVCCMigration struct {
	scope  ProtectedMVCCMigrationScope
	signer crypto.Signer
}

// The caller authenticates the archived baseline and pins the authorized
// replica signer through the protected Raft configuration before using this.
func WithProtectedMVCCMigration(scope ProtectedMVCCMigrationScope, signer crypto.Signer) PebbleStoreOption {
	return func(s *pebbleStore) { s.protectedMVCC = &protectedMVCCMigration{scope: scope, signer: signer} }
}

type mvccProtectedMigrationEvidence struct {
	Scope           ProtectedMVCCMigrationScope
	Activation      MVCCActivation
	Configuration   uint64
	Commit          uint64
	HoldFloor       uint64
	WALDigest       [32]byte
	SourceFormat    string
	TargetFormat    string
	SourceDigest    string
	CandidateDigest string
	LogicalDigest   [32]byte
	Generation      [16]byte
}

type mvccProtectedMigrationProof struct {
	Evidence  mvccProtectedMigrationEvidence
	PublicKey []byte
	Signature []byte
}

func protectedMVCCProofDigest(proof []byte) string {
	sum := sha256.Sum256(proof)
	return hex.EncodeToString(sum[:])
}

func validateProtectedMVCCBinding(evidence mvccProtectedMigrationEvidence, scope ProtectedMVCCMigrationScope, cut MVCCStartupCut) error {
	if !matchesProtectedMVCCScope(evidence, scope, cut) || !matchesProtectedMVCCCut(evidence, cut) ||
		!validProtectedMVCCProofDigests(evidence) {
		return errors.New("protected MVCC proof does not match its baseline, activation or replica")
	}
	return nil
}

func matchesProtectedMVCCScope(evidence mvccProtectedMigrationEvidence, scope ProtectedMVCCMigrationScope, cut MVCCStartupCut) bool {
	return evidence.Scope == scope && scope.Replica != 0 && scope.BaselineManifest != [32]byte{} &&
		scope.BaselineData != [32]byte{} && scope.BaselineCommit != 0 && cut.Activation.Group == scope.Identity.Group &&
		cut.Activation.Lineage == scope.Identity.Cluster
}

func matchesProtectedMVCCCut(evidence mvccProtectedMigrationEvidence, cut MVCCStartupCut) bool {
	return cut.Activation == evidence.Activation && evidence.Activation.Index > evidence.Scope.BaselineCommit &&
		evidence.Commit >= evidence.Activation.Index && cut.Commit >= evidence.Commit &&
		evidence.Configuration >= evidence.Activation.ConfigurationIndex && evidence.Configuration <= evidence.Commit
}

func validProtectedMVCCProofDigests(evidence mvccProtectedMigrationEvidence) bool {
	return evidence.TargetFormat == mvccV2Comparer.Name && (evidence.SourceFormat == "legacy-pebble" || (evidence.SourceFormat == mvccV2ComparerName && evidence.SourceDigest == evidence.CandidateDigest)) &&
		evidence.Generation != [16]byte{} && evidence.LogicalDigest != [32]byte{} && evidence.WALDigest != [32]byte{} &&
		len(evidence.SourceDigest) == sha256.Size*2 && len(evidence.CandidateDigest) == sha256.Size*2
}

func (s *pebbleStore) readProtectedMVCCProof(dir string, cut MVCCStartupCut) (mvccProtectedMigrationProof, []byte, error) {
	format, err := readMigrationFormat(dir)
	if err != nil {
		return mvccProtectedMigrationProof{}, nil, err
	}
	proof, raw, err := s.readProtectedMVCCProofFile(dir, cut)
	if err != nil {
		return proof, nil, err
	}
	if format.ProtectedEvidence != protectedMVCCProofDigest(raw) {
		return proof, nil, errors.New("protected MVCC proof differs from the format marker")
	}
	return proof, raw, nil
}

func (s *pebbleStore) readProtectedMVCCProofFile(dir string, cut MVCCStartupCut) (mvccProtectedMigrationProof, []byte, error) {
	var proof mvccProtectedMigrationProof
	raw, err := readProtectedMVCCProofBytes(dir)
	if err != nil {
		return proof, nil, err
	}
	if err := json.Unmarshal(raw, &proof); err != nil {
		return proof, nil, errors.WithStack(err)
	}
	if err := validateProtectedMVCCBinding(proof.Evidence, s.protectedMVCC.scope, cut); err != nil {
		return proof, nil, err
	}
	body, err := json.Marshal(proof.Evidence)
	if err != nil {
		return proof, nil, errors.WithStack(err)
	}
	err = raftbootstrap.VerifyMVCCMigrationEvidence(proof.PublicKey, proof.Signature, body, s.protectedMVCC.scope.SignerPin)
	return proof, raw, errors.WithStack(err)
}

func readProtectedMVCCProofBytes(dir string) ([]byte, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer root.Close()
	info, err := root.Lstat(mvccProtectedMigrationProofFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil, errors.Join(errProtectedMVCCProofAbsent, err)
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !info.Mode().IsRegular() || info.Size() > maxMVCCProtectedMigrationProof {
		return nil, errors.New("invalid protected MVCC proof file")
	}
	file, err := root.OpenFile(mvccProtectedMigrationProofFile, os.O_RDONLY, 0)
	if err != nil {
		return nil, errors.Wrap(err, "open existing protected MVCC proof")
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxMVCCProtectedMigrationProof+1))
	if err := errors.Join(err, file.Close()); err != nil {
		return nil, err
	}
	if len(raw) > maxMVCCProtectedMigrationProof {
		return nil, errors.New("protected MVCC proof exceeds size limit")
	}
	return raw, nil
}

func (s *pebbleStore) verifyProtectedMVCCStartup(ctx context.Context, db *pebble.DB, cut MVCCStartupCut) error {
	proof, _, err := s.readProtectedMVCCProof(s.dir, cut)
	if err != nil {
		return err
	}
	// An untouched migrated database can be checked again at the signed cut.
	// An installed snapshot or subsequent apply carries the immutable proof.
	if proof.Evidence.Commit != cut.Commit {
		return nil
	}
	digest := sha256.New()
	err = scanMigrationDB(ctx, db, func(key, value []byte) error {
		migrationDigestRow(digest, key, value)
		return nil
	})
	if err != nil {
		return err
	}
	if hex.EncodeToString(digest.Sum(nil)) != proof.Evidence.CandidateDigest {
		return errors.New("recovered FSM differs from the signed MVCC candidate")
	}
	return nil
}

func (s *pebbleStore) carryProtectedMVCCProof(candidate string, index uint64) error {
	if s.protectedMVCC == nil || s.keys != pebbleMemComparableKeys {
		return nil
	}
	activation, present, err := s.readMVCCActivation(s.db)
	if err != nil || !present {
		return errors.Join(errors.New("protected snapshot restore requires its current MVCC activation"), err)
	}
	record, proof, err := s.readProtectedMVCCProof(s.dir, MVCCStartupCut{Activation: activation, Commit: index})
	if err != nil {
		return err
	}
	if index <= record.Evidence.Commit {
		return errors.New("protected Raft snapshot does not advance the signed migration cut")
	}
	if err := writeMigrationFile(candidate, mvccProtectedMigrationProofFile, proof); err != nil {
		return err
	}
	result, err := readMigrationFormat(candidate)
	if err != nil {
		return err
	}
	result.ProtectedEvidence = protectedMVCCProofDigest(proof)
	return writeMigrationFormat(candidate, result)
}

// SignProtectedV2Cut enrolls a native v2 database during explicit offline
// provisioning under exclusive Raft ownership. It can finish publishing an
// interrupted enrollment after verifying the same stopped cut and signed proof.
// Normal startup only verifies existing evidence.
func SignProtectedV2Cut(ctx context.Context, dir string, cipher *encryption.Cipher, option PebbleStoreOption, verify func(MVCCActivation, uint64) ([32]byte, error)) error {
	view := &pebbleStore{dir: dir, cipher: cipher, keys: pebbleMemComparableKeys}
	option(view)
	if view.protectedMVCC == nil || verify == nil {
		return errors.New("protected provision requires a pinned signer and WAL verifier")
	}
	format, err := readMigrationFormat(dir)
	if err != nil {
		return err
	}
	if format.Format != mvccV2ComparerName {
		return errors.New("protected provisioning requires a native v2 store")
	}
	db, err := openMigrationDB(dir, mvccV2Comparer)
	if err != nil {
		return err
	}
	cut, digest, err := view.protectedV2Cut(ctx, db, verify)
	if err := errors.Join(err, db.Close()); err != nil {
		return err
	}
	return view.publishProtectedV2Cut(ctx, cut, digest, format)
}

func (s *pebbleStore) protectedV2Cut(ctx context.Context, db *pebble.DB, verify func(MVCCActivation, uint64) ([32]byte, error)) (MVCCStartupCut, string, error) {
	var cut MVCCStartupCut
	a, ok, err := s.readMVCCActivation(db)
	if err != nil || !ok {
		return cut, "", errors.Join(err, errors.New("missing v2 activation"))
	}
	cut.Activation = a
	cut.Commit, err = migrationAppliedIndex(db, s.keys.meta(metaAppliedIndexBytes))
	if err != nil {
		return cut, "", err
	}
	cut.WALDigest, err = verify(a, cut.Commit)
	if err != nil {
		return cut, "", err
	}
	s.minRetainedTS, err = readPebbleUint64(db, s.keys.meta(metaMinRetainedTSBytes))
	if err != nil {
		return cut, "", err
	}
	s.pendingMinRetainedTS, err = readPebbleUint64(db, s.keys.meta(metaPendingMinRetainedTSBytes))
	if err != nil {
		return cut, "", err
	}
	digest := sha256.New()
	err = scanMigrationDB(ctx, db, func(key, value []byte) error { migrationDigestRow(digest, key, value); return nil })
	return cut, hex.EncodeToString(digest.Sum(nil)), err
}

func (s *pebbleStore) publishProtectedV2Cut(ctx context.Context, cut MVCCStartupCut, digest string, format MemComparableMigrationResult) error {
	scope := s.protectedMVCC.scope
	logical, err := s.protectedMVCCLogicalDigest(ctx, s.dir)
	if err != nil {
		return err
	}
	evidence := mvccProtectedMigrationEvidence{Scope: scope, Activation: cut.Activation, Configuration: max(cut.ConfigurationIndex, cut.Activation.ConfigurationIndex),
		Commit: cut.Commit, HoldFloor: max(s.minRetainedTS, s.pendingMinRetainedTS), WALDigest: cut.WALDigest, SourceFormat: mvccV2ComparerName,
		TargetFormat: mvccV2ComparerName, SourceDigest: digest, CandidateDigest: digest, LogicalDigest: logical}
	initialFormat := MemComparableMigrationResult{Format: mvccV2ComparerName}
	proof, err := s.reuseOrSignProtectedV2Proof(cut, evidence, format == initialFormat)
	if err != nil {
		return err
	}
	result := MemComparableMigrationResult{Format: mvccV2ComparerName, SourceDigest: digest,
		CandidateDigest: digest, ProtectedEvidence: protectedMVCCProofDigest(proof)}
	if format == result {
		return syncPebbleDirectory(s.dir)
	}
	if format != initialFormat {
		return errors.New("protected MVCC enrollment differs from the existing format marker")
	}
	if err := writeMigrationFormat(s.dir, result); err != nil {
		return err
	}
	_, _, err = s.readProtectedMVCCProof(s.dir, cut)
	return err
}

func (s *pebbleStore) reuseOrSignProtectedV2Proof(cut MVCCStartupCut, evidence mvccProtectedMigrationEvidence, unenrolled bool) ([]byte, error) {
	proof, raw, err := s.readProtectedMVCCProofFile(s.dir, cut)
	if err == nil {
		evidence.Generation = proof.Evidence.Generation
		if proof.Evidence != evidence {
			return nil, errors.New("protected MVCC enrollment differs from the existing signed cut")
		}
		return raw, nil
	}
	if !unenrolled || !errors.Is(err, errProtectedMVCCProofAbsent) {
		return nil, err
	}
	return s.signProtectedV2Proof(cut, evidence)
}

func (s *pebbleStore) signProtectedV2Proof(cut MVCCStartupCut, evidence mvccProtectedMigrationEvidence) ([]byte, error) {
	if _, err := rand.Read(evidence.Generation[:]); err != nil {
		return nil, errors.WithStack(err)
	}
	if err := validateProtectedMVCCBinding(evidence, s.protectedMVCC.scope, cut); err != nil {
		return nil, err
	}
	message, err := json.Marshal(evidence)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	pub, signature, err := raftbootstrap.SignMVCCMigrationEvidence(s.protectedMVCC.signer, message, s.protectedMVCC.scope.SignerPin)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	proof, err := json.Marshal(mvccProtectedMigrationProof{Evidence: evidence, PublicKey: pub, Signature: signature})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return proof, publishMigrationFile(s.dir, mvccProtectedMigrationProofFile, proof)
}

func (s *pebbleStore) protectedMVCCLogicalDigest(ctx context.Context, path string) (value [32]byte, err error) {
	db, err := openMigrationDB(path, mvccV2Comparer)
	if err != nil {
		return value, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	digest := sha256.New()
	_, _ = digest.Write([]byte("elastickv/mvcc/logical-image/v1\x00"))
	err = scanMigrationDB(ctx, db, func(key, value []byte) error {
		legacy, err := normalizedMVCCKey(key)
		if err != nil {
			return err
		}
		if !hasMVCCEnvelope(legacy) {
			migrationDigestRow(digest, key, value)
			return nil
		}
		record, err := decodeValue(value)
		if err != nil {
			return err
		}
		plain, flags, err := s.decryptAuthenticatedForKey(key, record, record.Value)
		if err != nil {
			return err
		}
		payload, err := decompressAuthenticatedValue(plain, flags)
		if err != nil {
			return err
		}
		migrationDigestRow(digest, key, encodeValue(payload, record.Tombstone, record.ExpireAt, encStateCleartext))
		return nil
	})
	return [32]byte(digest.Sum(nil)), err
}
