package kv

import (
	"bufio"
	"bytes"
	"context"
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
	groupDir    string
	cipher      *encryption.Cipher
	preparation raftbootstrap.Digest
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

// Validate the staged stream or SST before replacing the live DB. Only a
// successful restore may apply the envelope header and publish this cut.
func (f *bootstrapCheckpointFSM) RestoreAt(index uint64, r io.Reader) error {
	validator, ok := f.store.(store.RaftControlSnapshotValidator)
	if !ok || index == 0 {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return f.restoreSnapshot(r, func(body io.Reader) error {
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
	return CaptureBootstrapCheckpoint(f.groupDir, f.store, f.NativeGroupIdentity(), index, f.preparation, f.cipher, func() (raftengine.Snapshot, error) {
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
	checkpoint, err := bootstrapCheckpointRows(st, id, index, pin)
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

func bootstrapCheckpointRows(st store.MVCCStore, id raftbootstrap.Identity, index uint64, pin raftbootstrap.Digest) (*slotCheckpoint, error) {
	metadata, ok := st.(store.RaftControlMetadataStore)
	if !ok {
		return nil, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	ctx := context.Background()
	prepared, err := ReadPreparedBootstrapActivation(ctx, metadata, id)
	if errors.Is(err, store.ErrKeyNotFound) && pin == (raftbootstrap.Digest{}) {
		return nil, nil
	} // Activated v1 groups that predate preparation.
	if err != nil {
		return nil, err
	}
	if prepared.ManifestDigest != pin {
		return nil, errors.Wrap(raftbootstrap.ErrInconsistent, "checkpoint preparation differs from WAL identity")
	}
	p, err := readAppliedBootstrapPolicy(ctx, metadata, id, index)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil, ValidateUnactivatedCheckpoint(ctx, metadata, prepared, index)
	} // Activation is still in the future.
	if err != nil {
		return nil, err
	}
	return activeCheckpointRows(ctx, metadata, id, index, prepared, p)
}

func activeCheckpointRows(ctx context.Context, metadata BootstrapMetadataReader, id raftbootstrap.Identity, index uint64, prepared PreparedBootstrapActivation, p raftbootstrap.PolicyRecord) (*slotCheckpoint, error) {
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
	if err := validateCheckpointPolicy(prepared.Probe.BaselineContext, p); err != nil {
		return nil, err
	}
	rows, err := captureProofRows(ctx, metadata, id, r)
	if err != nil {
		return nil, err
	}
	return &slotCheckpoint{activation: r.Entry.Index, cut: index, rows: rows, tso: id.Group == 0}, nil
}

func validateCheckpointPolicy(baseline raftbootstrap.BaselineContext, p raftbootstrap.PolicyRecord) error {
	// Compaction would discard the independent WAL evidence needed to
	// authenticate a later reservation on recovery. Only activation has a
	// portable quorum certificate in this format.
	if p.Generation != 1 {
		if p.Reservation == nil {
			return errors.Wrap(raftbootstrap.ErrInconsistent, "policy generation lacks a replicated transition")
		}
		return errors.Wrap(raftengine.ErrSnapshotDeferred, "retain committed membership reservation")
	}
	return ValidateInitialActivationPolicy(baseline, p)
}

func captureProofRows(ctx context.Context, metadata BootstrapMetadataReader, id raftbootstrap.Identity, r raftbootstrap.ActivationReceipt) (map[string][]byte, error) {
	rows := make(map[string][]byte)
	for _, prefix := range []string{slotPublicationPrefix, "J/activation-prepared/", "P/"} {
		key, err := bootstrapActivationMetadataKey(prefix, id)
		if err != nil {
			return nil, err
		}
		rows[string(key)], err = metadata.ReadRaftControlMetadata(ctx, key)
		if err != nil {
			return nil, errors.WithStack(err)
		}
	}
	key, err := raftbootstrap.ReceiptKey(r.Entry)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	rows[string(key)], err = raftbootstrap.EncodeActivationReceipt(r)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return rows, nil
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
		for k, want := range s.rows {
			got, err := read([]byte(k))
			if err != nil || !bytes.Equal(got, want) {
				return errors.Join(raftbootstrap.ErrInconsistent, err)
			}
		}
		return nil
	})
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
