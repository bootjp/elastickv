package clusterbootstrap

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
)

const activationSlotFile = "activation-committed-slot.v1"
const maxActivationSlotFile = 4096

type activationSlotCertificate struct {
	Entry     raftbootstrap.EntryIdentity
	Signature []byte
}

// Record locally witnessed committed activation outside the replaceable FSM.
func (spec *GroupBootstrapSpec) recordCommittedActivation(id etcd.WALIdentity, applied raftengine.AppliedEntryIdentity, payload []byte) error {
	entry, matched, err := committedActivationEntry(id, applied, payload)
	if err != nil || !matched {
		return err
	}
	return spec.certifyActivationSlot(id, entry)
}

func committedActivationEntry(id etcd.WALIdentity, applied raftengine.AppliedEntryIdentity, payload []byte) (raftbootstrap.EntryIdentity, bool, error) {
	var entry raftbootstrap.EntryIdentity
	command, matched, err := raftbootstrap.ParseActivationCommand(payload)
	if err != nil || !matched {
		return entry, matched, errors.WithStack(err)
	}
	if command.Proof != nil {
		return entry, false, nil
	}
	digest, err := raftbootstrap.BaselineManifestDigest(command.Manifest)
	if err != nil {
		return entry, true, errors.WithStack(err)
	}
	if digest != id.PreparationDigest || command.Manifest.Identity != id.Identity || applied.Type != 0 ||
		applied.Index <= command.Manifest.CommitIndex || applied != raftengine.NewAppliedEntryIdentity(applied.Index, applied.Term, 0, payload) {
		return entry, true, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return raftbootstrap.EntryIdentity{Cluster: id.Identity.Cluster, Group: id.Identity.Group, Index: applied.Index, Term: applied.Term, Digest: applied.Digest}, true, nil
}

func activationSlotMessage(id etcd.WALIdentity, entry raftbootstrap.EntryIdentity) ([]byte, error) {
	raw, err := raftbootstrap.EncodeEntryIdentity(entry)
	if err != nil || entry.Cluster != id.Identity.Cluster || entry.Group != id.Identity.Group || id.PreparationDigest == (raftbootstrap.Digest{}) {
		return nil, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	msg := binary.BigEndian.AppendUint64([]byte("elastickv/committed-activation-slot/v1\x00"), id.NodeID)
	msg = append(msg, id.BaselineDigest[:]...)
	msg = append(msg, id.PreparationDigest[:]...)
	return append(msg, raw...), nil
}

func (spec *GroupBootstrapSpec) slotSigningKey(id etcd.WALIdentity) (*x509.Certificate, x509.SignatureAlgorithm, crypto.Hash, error) {
	cfg := spec.Config
	if cfg == nil || cfg.Local.Member != id.NodeID || cfg.Local.Cluster != id.Identity.Cluster || cfg.ClientTLS == nil || len(cfg.ClientTLS.Certificates) != 1 || len(cfg.ClientTLS.Certificates[0].Certificate) == 0 {
		return nil, 0, 0, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	cert, err := x509.ParseCertificate(cfg.ClientTLS.Certificates[0].Certificate[0])
	if err != nil || sha256.Sum256(cert.RawSubjectPublicKeyInfo) != cfg.Local.Key {
		return nil, 0, 0, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return slotKeyAlgorithm(cert)
}
func slotKeyAlgorithm(cert *x509.Certificate) (*x509.Certificate, x509.SignatureAlgorithm, crypto.Hash, error) {
	switch cert.PublicKey.(type) {
	case ed25519.PublicKey:
		return cert, x509.PureEd25519, 0, nil
	case *ecdsa.PublicKey:
		return cert, x509.ECDSAWithSHA256, crypto.SHA256, nil
	case *rsa.PublicKey:
		return cert, x509.SHA256WithRSA, crypto.SHA256, nil
	default:
		return nil, 0, 0, errors.WithStack(raftbootstrap.ErrUnsupported)
	}
}

func (spec *GroupBootstrapSpec) loadActivationSlot(id etcd.WALIdentity) (raftbootstrap.EntryIdentity, error) {
	var c activationSlotCertificate
	path := filepath.Join(spec.Dir, activationSlotFile)
	info, err := os.Lstat(path)
	if err != nil {
		return c.Entry, errors.WithStack(err)
	}
	if !info.Mode().IsRegular() || info.Size() > maxActivationSlotFile {
		return c.Entry, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return c.Entry, errors.WithStack(err)
	}
	if err = json.Unmarshal(raw, &c); err != nil {
		return raftbootstrap.EntryIdentity{}, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	message, err := activationSlotMessage(id, c.Entry)
	if err != nil {
		return raftbootstrap.EntryIdentity{}, err
	}
	cert, alg, _, err := spec.slotSigningKey(id)
	if err != nil {
		return raftbootstrap.EntryIdentity{}, err
	}
	if err = cert.CheckSignature(alg, message, c.Signature); err != nil {
		return raftbootstrap.EntryIdentity{}, errors.Wrap(raftbootstrap.ErrInconsistent, "invalid committed activation slot signature")
	}
	return c.Entry, nil
}

func (spec *GroupBootstrapSpec) certifyActivationSlot(id etcd.WALIdentity, entry raftbootstrap.EntryIdentity) error {
	existing, err := spec.loadActivationSlot(id)
	if err == nil {
		if existing != entry {
			return errors.WithStack(raftbootstrap.ErrInconsistent)
		}
		return syncActivationSlotDirectory(spec.Dir)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	message, err := activationSlotMessage(id, entry)
	if err != nil {
		return err
	}
	cert, alg, hash, err := spec.slotSigningKey(id)
	if err != nil {
		return err
	}
	signer, ok := spec.Config.ClientTLS.Certificates[0].PrivateKey.(crypto.Signer)
	if !ok {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	sig, err := crypto.SignMessage(signer, rand.Reader, message, hash)
	if err != nil {
		return errors.WithStack(err)
	}
	if err = cert.CheckSignature(alg, message, sig); err != nil {
		return errors.WithStack(err)
	}
	data, err := json.Marshal(activationSlotCertificate{Entry: entry, Signature: sig})
	if err != nil {
		return errors.WithStack(err)
	}
	return writeSlotCache(spec.Dir, data)
}
func writeSlotCache(dir string, data []byte) error {
	f, err := os.CreateTemp(dir, ".activation-committed-slot-*")
	if err != nil {
		return errors.WithStack(err)
	}
	defer os.Remove(f.Name())
	_, writeErr := f.Write(data)
	if err := errors.Join(writeErr, f.Sync(), f.Close()); err != nil {
		return err
	}
	if err := os.Link(f.Name(), filepath.Join(dir, activationSlotFile)); err != nil {
		return errors.WithStack(err)
	}
	return syncActivationSlotDirectory(dir)
}

func syncActivationSlotDirectory(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.Join(f.Sync(), f.Close())
}

// A pre-upgrade member may already have applied activation. Backfill the
// certificate from the canonical committed suffix while it is still available.
// The callback runs under native root ownership with the WAL identity already
// verified by loadVerifiedBootstrapPolicy. A compacted slot has no such proof.
func (spec *GroupBootstrapSpec) validateActivationSlot(id etcd.WALIdentity, state etcd.RecoveredState, index uint64, proof *raftbootstrap.SlotProof, validate func(raftbootstrap.EntryIdentity, []byte) error) error {
	hard := state.HardState()
	if index == 0 || index > hard.GetCommit() {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	cached, err := spec.optionalCachedSlot(id)
	if err != nil {
		return err
	}
	cut := state.SnapshotCut()
	retained, err := readCommittedActivation(filepath.Join(spec.Dir, "wal"), index)
	if err != nil {
		return err
	}
	actual, payload, err := spec.retainedActivationSlot(id, index, retained)
	if err != nil {
		return err
	}
	entry, err := selectActivationSlot(index, hard.GetTerm(), cut.Index, cut.Term, cached, actual, proof)
	if err != nil {
		return err
	}
	if err := validate(entry, payload); err != nil {
		return err
	}
	if proof != nil {
		return nil
	}
	return spec.certifyActivationSlot(id, entry)
}

func (spec *GroupBootstrapSpec) optionalCachedSlot(id etcd.WALIdentity) (raftbootstrap.EntryIdentity, error) {
	c, err := spec.loadActivationSlot(id)
	if errors.Is(err, os.ErrNotExist) {
		return raftbootstrap.EntryIdentity{}, nil
	}
	return c, err
}

func selectActivationSlot(index, hardTerm, cutIndex, cutTerm uint64, cached, actual raftbootstrap.EntryIdentity, proof *raftbootstrap.SlotProof) (raftbootstrap.EntryIdentity, error) {
	entry := actual
	if cutIndex < index && actual.Index == 0 {
		return entry, errors.Wrap(raftbootstrap.ErrInconsistent, "missing retained committed activation")
	}
	if proof != nil {
		entry = proof.Receipt.Entry
		if actual.Index != 0 && actual != entry {
			return entry, errors.Wrap(raftbootstrap.ErrInconsistent, "retained activation contradicts quorum proof")
		}
	} else if cutIndex >= index || actual.Index == 0 {
		return entry, errors.Wrap(raftbootstrap.ErrInconsistent, "activation slot compacted or missing without a portable committed-slot certificate")
	}
	if !matchesSlotIdentity(entry, index, cached) || !slotTermFits(entry, hardTerm, cutIndex, cutTerm) {
		return entry, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return entry, nil
}
func slotTermFits(entry raftbootstrap.EntryIdentity, hardTerm, cutIndex, cutTerm uint64) bool {
	if entry.Term > hardTerm {
		return false
	}
	if entry.Index == cutIndex {
		return entry.Term == cutTerm
	}
	if entry.Index > cutIndex {
		return entry.Term >= cutTerm
	}
	return entry.Term <= cutTerm
}

func (spec *GroupBootstrapSpec) retainedActivationSlot(id etcd.WALIdentity, index uint64, e *raftpb.Entry) (raftbootstrap.EntryIdentity, []byte, error) {
	var zero raftbootstrap.EntryIdentity
	if e == nil {
		return zero, nil, nil
	}
	const header = 9
	if e.GetIndex() != index || e.GetTerm() == 0 || e.GetType() != raftpb.EntryNormal || len(e.Data) <= header || e.Data[0] != 1 {
		return zero, nil, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	payload, err := spec.activationPlaintext(index, e.Data[header:])
	if err != nil {
		return zero, nil, err
	}
	entry, matched, err := committedActivationEntry(id, raftengine.NewAppliedEntryIdentity(index, e.GetTerm(), 0, payload), payload)
	if err != nil || !matched {
		return zero, nil, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return entry, payload, nil
}
func (spec *GroupBootstrapSpec) activationPlaintext(index uint64, payload []byte) ([]byte, error) {
	if spec.Domain != nil && spec.Domain.Encryption != nil {
		w := spec.Domain.Encryption.wiring
		if cut := w.RaftEnvelope.RaftEnvelopeCutoverIndex(); cut != 0 && index > cut {
			p, err := encryption.UnwrapRaftPayload(w.Cipher, payload)
			return p, errors.WithStack(err)
		}
	}
	return payload, nil
}

func matchesSlotIdentity(entry raftbootstrap.EntryIdentity, index uint64, cache raftbootstrap.EntryIdentity) bool {
	return entry.Index == index && (cache.Index == 0 || cache == entry)
}
