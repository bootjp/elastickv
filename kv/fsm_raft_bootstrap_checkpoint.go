package kv

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// Embed the concrete data FSM to preserve every native optional capability.
type bootstrapCheckpointFSM struct {
	*kvFSM
	groupDir       string
	cipher         *encryption.Cipher
	preparation    raftbootstrap.Digest
	validatePolicy checkpointPolicyValidator
}

func NewBootstrapCheckpointFSM(st store.MVCCStore, clock *HLC, tracker *ActiveTimestampTracker, cipher *encryption.Cipher, opts ...FSMOption) FSM {
	f, ok := NewKvFSMWithHLCAndTracker(st, clock, tracker, opts...).(*kvFSM)
	if !ok {
		panic("unexpected protected KV FSM implementation")
	}
	return &bootstrapCheckpointFSM{kvFSM: f, cipher: cipher}
}

func (f *bootstrapCheckpointFSM) BindPreparation(pin raftbootstrap.Digest, dir string) {
	f.preparation, f.groupDir = pin, dir
}

// BindCheckpointPolicyValidator installs the startup owner's independent WAL
// or persisted learner-grant verifier before snapshot capture starts.
func (f *bootstrapCheckpointFSM) BindCheckpointPolicyValidator(validate func(BootstrapMetadataReader, PreparedBootstrapActivation, raftbootstrap.PolicyRecord, uint64) error) {
	f.validatePolicy = validate
}

type checkpointPolicyValidator = func(BootstrapMetadataReader, PreparedBootstrapActivation, raftbootstrap.PolicyRecord, uint64) error

// Validate the staged stream or SST before replacing the live DB. Only a
// successful restore may apply the envelope header and publish this cut.
func (f *bootstrapCheckpointFSM) RestoreAt(index uint64, r io.Reader) error {
	validator, ok := f.store.(store.RaftControlSnapshotValidator)
	if !ok || index == 0 {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return f.restoreSnapshot(r, func(body io.Reader, _ encryption.SnapshotCheckpoint) error {
		return validator.RestoreRaftControlSnapshot(context.Background(), body, func(applied uint64, _ func([]byte) ([]byte, error)) error {
			if applied != index {
				return errors.Wrapf(raftbootstrap.ErrInconsistent, "snapshot body applied index %d differs from selected cut %d", applied, index)
			}
			return nil
		})
	})
}

func (*bootstrapCheckpointFSM) AllowUnindexedSnapshotFallback() bool { return false }

func (f *bootstrapCheckpointFSM) CaptureOwnerSnapshotAt(index uint64) (raftengine.Snapshot, error) {
	if !supportsIndexedStoreSnapshot(f.store) {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	return captureBootstrapCheckpoint(f.groupDir, f.store, f.NativeGroupIdentity(), index, f.preparation, f.cipher, f.validatePolicy, func() (raftengine.Snapshot, error) {
		return f.kvFSM.CaptureOwnerSnapshotAt(index)
	})
}

type slotCheckpoint struct {
	groupDir string
	raftengine.Snapshot
	cipher     *encryption.Cipher
	tso        bool
	rows       map[string][]byte
	cut        uint64
	activation uint64
}

func CaptureBootstrapCheckpoint(dir string, st store.MVCCStore, id raftbootstrap.Identity, index uint64, pin raftbootstrap.Digest, cipher *encryption.Cipher, capture func() (raftengine.Snapshot, error)) (raftengine.Snapshot, error) {
	return captureBootstrapCheckpoint(dir, st, id, index, pin, cipher, nil, capture)
}

func captureBootstrapCheckpoint(dir string, st store.MVCCStore, id raftbootstrap.Identity, index uint64, pin raftbootstrap.Digest, cipher *encryption.Cipher, validate checkpointPolicyValidator, capture func() (raftengine.Snapshot, error)) (raftengine.Snapshot, error) {
	checkpoint, err := bootstrapCheckpointRows(st, id, index, pin, validate)
	if err != nil {
		return nil, err
	}
	snap, err := capture()
	if err != nil || checkpoint == nil {
		return snap, err
	}
	checkpoint.Snapshot, checkpoint.cipher, checkpoint.groupDir = snap, cipher, dir
	return checkpoint, nil
}

func bootstrapCheckpointRows(st store.MVCCStore, id raftbootstrap.Identity, index uint64, pin raftbootstrap.Digest, validate checkpointPolicyValidator) (*slotCheckpoint, error) {
	metadata, ok := st.(store.RaftControlMetadataStore)
	if !ok {
		return nil, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	ctx := context.Background()
	rows := &checkpointProofReader{BootstrapMetadataReader: metadata, rows: make(map[string][]byte)}
	prepared, err := ReadPreparedBootstrapActivation(ctx, rows, id)
	if errors.Is(err, store.ErrKeyNotFound) && pin == (raftbootstrap.Digest{}) {
		return nil, nil
	} // Activated v1 groups that predate preparation.
	if err != nil {
		return nil, err
	}
	if prepared.ManifestDigest != pin {
		return nil, errors.Wrap(raftbootstrap.ErrInconsistent, "checkpoint preparation differs from WAL identity")
	}
	p, err := readAppliedBootstrapPolicy(ctx, rows, id, index)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil, ValidateUnactivatedCheckpoint(ctx, metadata, prepared, index)
	} // Activation is still in the future.
	if err != nil {
		return nil, err
	}
	return activeCheckpointRows(ctx, rows, id, index, prepared, p, validate)
}

func activeCheckpointRows(ctx context.Context, metadata *checkpointProofReader, id raftbootstrap.Identity, index uint64, prepared PreparedBootstrapActivation, p raftbootstrap.PolicyRecord, validate checkpointPolicyValidator) (*slotCheckpoint, error) {
	cmd, err := ReadSlotPublication(ctx, metadata, id)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil, errors.Wrap(raftengine.ErrSnapshotDeferred, "waiting for committed activation certificate")
	}
	if err != nil {
		return nil, err
	}
	r := cmd.Proof.Receipt
	if r.ManifestDigest != prepared.ManifestDigest || r.Entry.Index != p.ActivationIndex || index <= r.Entry.Index {
		return nil, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if err := matchBootstrapLocalEvidence(prepared.Probe, cmd.Manifest); err != nil {
		return nil, err
	}
	if err := ValidateRecoveredActivationReceipt(ctx, metadata, prepared, p.ActivationIndex, r.Entry); err != nil {
		return nil, err
	}
	if err := verifySignedCheckpointReceipt(metadata, r); err != nil {
		return nil, err
	}
	if err := validateCheckpointPolicy(ctx, metadata, prepared, p, index, validate); err != nil {
		return nil, err
	}
	return &slotCheckpoint{activation: r.Entry.Index, cut: index, rows: metadata.rows, tso: id.Group == 0}, nil
}

func verifySignedCheckpointReceipt(metadata *checkpointProofReader, r raftbootstrap.ActivationReceipt) error {
	// Keep the exported receipt byte-for-byte equal to the signed slot proof.
	key, err := raftbootstrap.ReceiptKey(r.Entry)
	if err != nil {
		return errors.WithStack(err)
	}
	signed, err := raftbootstrap.EncodeActivationReceipt(r)
	if err != nil || !bytes.Equal(metadata.rows[string(key)], signed) {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}

// Retain the exact proof bytes consumed during validation for the exported
// body check, including the receipt rows read by the native policy verifier.
type checkpointProofReader struct {
	BootstrapMetadataReader
	rows map[string][]byte
}

func (r *checkpointProofReader) ReadRaftControlMetadata(ctx context.Context, key []byte) ([]byte, error) {
	raw, err := r.BootstrapMetadataReader.ReadRaftControlMetadata(ctx, key)
	// Missing migration identity and adoption epoch rows also attest the
	// reader floor. Use nil for absence, distinct from a present empty row.
	var proof []byte
	switch {
	case err == nil:
		proof = append([]byte{}, raw...)
	case !errors.Is(err, store.ErrKeyNotFound):
		return nil, errors.WithStack(err)
	}
	if prev, ok := r.rows[string(key)]; ok && ((prev == nil) != (proof == nil) || !bytes.Equal(prev, proof)) {
		return nil, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	r.rows[string(key)] = proof
	return raw, errors.WithStack(err)
}

func validateCheckpointPolicy(ctx context.Context, metadata BootstrapMetadataReader, prepared PreparedBootstrapActivation, p raftbootstrap.PolicyRecord, index uint64, validate checkpointPolicyValidator) error {
	if p.Generation == 1 {
		return ValidateGenerationOnePolicy(ctx, metadata, prepared.Probe.BaselineContext, p, index)
	}
	if p.Reservation != nil {
		return errors.Wrap(raftengine.ErrSnapshotDeferred, "retain committed membership reservation")
	}
	if p.Identity.Group == 0 || p.Generation != 3 || len(p.TerminalOperations) != 1 || p.TerminalOperations[0].Outcome != raftbootstrap.MembershipCompleted {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if validate == nil {
		return errors.Wrap(raftengine.ErrSnapshotDeferred, "missing independent learner admission verifier")
	}
	if err := validate(metadata, prepared, p, index); err != nil {
		return err
	}
	return validateCheckpointLearnerAdd(ctx, metadata, p)
}

func validateCheckpointLearnerAdd(ctx context.Context, metadata BootstrapMetadataReader, p raftbootstrap.PolicyRecord) error {
	// The applied add records the participation derived for this exact admission.
	// A nonzero participation from a prior add of the same member is stale.
	added := p.LastConfigurationIndex
	key, err := raftbootstrap.ReceiptKeyAt(p.Identity, added)
	if err != nil {
		return errors.WithStack(err)
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, key)
	if err != nil {
		return errors.WithStack(err)
	}
	var add raftengine.ProtectedLearnerAdd
	if err := json.Unmarshal(raw, &add); err != nil {
		return errors.WithStack(err)
	}
	digest, err := raftbootstrap.PolicyDigest(p)
	if err != nil || add.AfterPolicy != digest || !matchesActivationIndex(add.Entry, p.Identity, added) || add.Entry.Term == 0 || add.Entry.Digest == (raftbootstrap.Digest{}) {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return validateCheckpointLearnerRequest(p, add)
}

func validateCheckpointLearnerRequest(p raftbootstrap.PolicyRecord, add raftengine.ProtectedLearnerAdd) error {
	op := p.TerminalOperations[0]
	expected := learnerSnapshotRequestsForConfiguration(store.MVCCActivation{Group: p.Identity.Group, Lineage: p.Identity.Cluster}, p.LastConfigurationIndex, []uint64{op.Member}, nil)
	if len(expected) != 1 || add.Request != expected[0] || add.Change.ID != op.ID || add.Change.Transition != raftbootstrap.TransitionAddLearner || add.Change.Candidate.ID != op.Member {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return nil
}

func ValidateUnactivatedCheckpoint(ctx context.Context, metadata BootstrapMetadataReader, prepared PreparedBootstrapActivation, applied uint64) error {
	id := prepared.Probe.Identity
	for _, prefix := range []string{slotPublicationPrefix, "B/activation/"} {
		key, err := bootstrapActivationMetadataKey(prefix, id)
		if err != nil {
			return err
		}
		_, err = metadata.ReadRaftControlMetadata(ctx, key)
		if !errors.Is(err, store.ErrKeyNotFound) {
			return errors.Join(raftbootstrap.ErrInconsistent, err)
		}
	}
	return validatePreparedReceipts(ctx, metadata, prepared, applied)
}

// Before activation the applier cannot have emitted a receipt. Check the
// entire identity prefix, including slots above the claimed snapshot cut.
func validatePreparedReceipts(ctx context.Context, metadata BootstrapMetadataReader, prepared PreparedBootstrapActivation, applied uint64) error {
	if applied < prepared.Probe.CommitIndex {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	prefix, err := bootstrapActivationMetadataKey(store.RaftControlReceiptKeyPrefix, prepared.Probe.Identity)
	if err != nil {
		return err
	}
	scanner, ok := metadata.(interface {
		HasRaftControlMetadataPrefix(context.Context, []byte) (bool, error)
	})
	if !ok {
		return errors.Wrap(raftbootstrap.ErrInconsistent, "receipt prefix lookup unavailable")
	}
	present, err := scanner.HasRaftControlMetadataPrefix(ctx, prefix)
	if err != nil {
		return errors.WithStack(err)
	}
	if present {
		return errors.Wrap(raftbootstrap.ErrInconsistent, "activation receipt without policy")
	}
	return nil
}

// Verify the actual exported stream (including native SST bodies) on the
// snapshot writer. A failed verification propagates before descriptor/WAL save.
func (s *slotCheckpoint) WriteTo(w io.Writer) (int64, error) {
	r, pw := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := s.verify(r)
		_ = r.CloseWithError(err)
		done <- err
	}()
	n, err := s.Snapshot.WriteTo(io.MultiWriter(w, pw))
	_ = pw.CloseWithError(err)
	return n, errors.Join(err, <-done)
}

func (s *slotCheckpoint) verify(input io.Reader) (retErr error) {
	body := bufio.NewReader(input)
	if s.tso {
		if err := ReadTSOControlSnapshotHeader(body); err != nil {
			return err
		}
	} else if _, _, _, err := ReadSnapshotHeaderWithCheckpoint(body); err != nil {
		return err
	}
	return InspectBootstrapSnapshotBody(s.groupDir, body, s.cipher, func(applied uint64, read func([]byte) ([]byte, error)) error {
		if applied <= s.activation || applied != s.cut {
			return errors.WithStack(raftbootstrap.ErrInconsistent)
		}
		return s.verifyProofRows(read)
	})
}

func (s *slotCheckpoint) verifyProofRows(read func([]byte) ([]byte, error)) error {
	for k, want := range s.rows {
		got, err := read([]byte(k))
		if want == nil && errors.Is(err, store.ErrKeyNotFound) {
			continue
		}
		if err != nil || want == nil || !bytes.Equal(got, want) {
			return errors.Join(raftbootstrap.ErrInconsistent, err)
		}
	}
	return nil
}

// InspectBootstrapSnapshotBody decodes a candidate on private storage. The caller
// uses the same read-only key material as the destination FSM.
func InspectBootstrapSnapshotBody(group string, body io.Reader, cipher *encryption.Cipher, validate func(uint64, func([]byte) ([]byte, error)) error) error {
	return withInspectionStore(group, cipher, func(st store.MVCCStore) error {
		validator, ok := st.(store.RaftControlSnapshotValidator)
		if !ok {
			return errors.WithStack(raftbootstrap.ErrInconsistent)
		}
		return errors.WithStack(validator.RestoreRaftControlSnapshot(context.Background(), body, validate))
	})
}

// InspectBootstrapSnapshotMetadata makes the fully decoded private database
// available for point and prefix reads until validate returns.
func InspectBootstrapSnapshotMetadata(group string, body io.Reader, cipher *encryption.Cipher, validate func(uint64, BootstrapMetadataReader) error) error {
	return withInspectionStore(group, cipher, func(st store.MVCCStore) error {
		rows, ok := st.(interface {
			BootstrapMetadataReader
			durableBootstrapIndex
		})
		if !ok {
			return errors.WithStack(raftbootstrap.ErrInconsistent)
		}
		if err := st.Restore(body); err != nil {
			return errors.WithStack(err)
		}
		applied, present, err := rows.LastAppliedIndex()
		if err != nil || !present {
			return errors.Join(raftbootstrap.ErrInconsistent, err)
		}
		return validate(applied, rows)
	})
}

func withInspectionStore(group string, cipher *encryption.Cipher, inspect func(store.MVCCStore) error) (retErr error) {
	work, err := newCheckpointWork(group)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { retErr = errors.Join(retErr, work.close()) }()
	st, err := store.NewPebbleStore(filepath.Join(work.dir.Name(), "fsm.db"), store.WithRecoveryDecryption(cipher))
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { retErr = errors.Join(retErr, st.Close()) }()
	return inspect(st)
}
