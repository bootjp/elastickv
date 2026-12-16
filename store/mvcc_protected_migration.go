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
	"path/filepath"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const mvccProtectedMigrationProofFile = "ELASTICKV-MVCC-PROTECTED-MIGRATION"
const maxMVCCProtectedMigrationProof = 64 << 10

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

func (s *pebbleStore) sealProtectedMVCCMigration(ctx context.Context, stage string, cut MVCCStartupCut, result MemComparableMigrationResult) error {
	scope := s.protectedMVCC.scope
	logical, err := s.protectedMVCCLogicalDigest(ctx, stage)
	if err != nil {
		return err
	}
	evidence := mvccProtectedMigrationEvidence{Scope: scope, Activation: cut.Activation, Configuration: max(cut.ConfigurationIndex, cut.Activation.ConfigurationIndex),
		Commit: cut.Commit, HoldFloor: max(s.minRetainedTS, s.pendingMinRetainedTS), WALDigest: cut.WALDigest, SourceFormat: "legacy-pebble",
		TargetFormat: result.Format, SourceDigest: result.SourceDigest, CandidateDigest: result.CandidateDigest, LogicalDigest: logical}
	if _, err := rand.Read(evidence.Generation[:]); err != nil {
		return errors.WithStack(err)
	}
	if err := validateProtectedMVCCBinding(evidence, scope, cut); err != nil {
		return err
	}
	message, err := json.Marshal(evidence)
	if err != nil {
		return errors.WithStack(err)
	}
	pub, signature, err := raftbootstrap.SignMVCCMigrationEvidence(s.protectedMVCC.signer, message, scope.SignerPin)
	if err != nil {
		return errors.WithStack(err)
	}
	proof, err := json.Marshal(mvccProtectedMigrationProof{Evidence: evidence, PublicKey: pub, Signature: signature})
	if err != nil {
		return errors.WithStack(err)
	}
	if err := writeMigrationFile(stage, mvccProtectedMigrationProofFile, proof); err != nil {
		return err
	}
	result.ProtectedEvidence = protectedMVCCProofDigest(proof)
	if err := writeMigrationFormat(stage, result); err != nil {
		return err
	}
	_, _, err = s.readProtectedMVCCProof(stage, cut)
	return err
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
	return evidence.TargetFormat == mvccV2Comparer.Name && evidence.SourceFormat == "legacy-pebble" &&
		evidence.Generation != [16]byte{} && evidence.LogicalDigest != [32]byte{} && evidence.WALDigest != [32]byte{} &&
		len(evidence.SourceDigest) == sha256.Size*2 && len(evidence.CandidateDigest) == sha256.Size*2
}

func (s *pebbleStore) readProtectedMVCCProof(dir string, cut MVCCStartupCut) (mvccProtectedMigrationProof, []byte, error) {
	var proof mvccProtectedMigrationProof
	format, err := readMigrationFormat(dir)
	if err != nil {
		return proof, nil, err
	}
	file, err := atomicdir.OpenFile(filepath.Join(dir, mvccProtectedMigrationProofFile), os.O_RDONLY, 0)
	if err != nil {
		return proof, nil, errors.WithStack(err)
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxMVCCProtectedMigrationProof+1))
	if err := errors.Join(err, file.Close()); err != nil {
		return proof, nil, err
	}
	if len(raw) > maxMVCCProtectedMigrationProof || format.ProtectedEvidence != protectedMVCCProofDigest(raw) {
		return proof, nil, errors.New("protected MVCC proof differs from the format marker")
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

func (s *pebbleStore) protectedMVCCLogicalDigest(ctx context.Context, path string) (value [32]byte, err error) {
	db, err := openMigrationDB(path, mvccV2Comparer, true)
	if err != nil {
		return value, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	digest := sha256.New()
	_, _ = digest.Write([]byte("elastickv/mvcc/logical-image/v1\x00"))
	err = scanMigrationDB(ctx, db, func(key, value []byte) error {
		legacy, err := legacyKeyFromMVCCV2(nil, key)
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
