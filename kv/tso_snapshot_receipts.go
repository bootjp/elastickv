package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type retainedTSOControl struct {
	policy  raftbootstrap.PolicyRecord
	applied uint64
}

func readRetainedTSOControl(ctx context.Context, rows BootstrapMetadataReader, id raftbootstrap.Identity) (retainedTSOControl, error) {
	var r retainedTSOControl
	if id == (raftbootstrap.Identity{}) {
		return r, nil
	}
	p, err := readAppliedBootstrapPolicy(ctx, rows, id, ^uint64(0))
	if errors.Is(err, store.ErrKeyNotFound) {
		return r, nil
	}
	if err != nil {
		return r, err
	}
	r.policy = p
	raw, err := rows.ReadRaftControlMetadata(ctx, []byte(tsoControlStateKey))
	if err != nil {
		return r, errors.WithStack(err)
	}
	_, r.applied, _, err = decodeTSOControlState(raw)
	return r, err
}

func walkTSOReceipts(ctx context.Context, rows BootstrapMetadataReader, prefix []byte, first, applied uint64, visit func(uint64, []byte, []byte) error) error {
	key := binary.BigEndian.AppendUint64(prefix, 0)
	for index := first; index <= applied; {
		binary.BigEndian.PutUint64(key[len(prefix):], index)
		end, err := emptyReceiptBlock(ctx, rows, key, index, applied)
		if err != nil {
			return err
		}
		if end == index {
			raw, err := rows.ReadRaftControlMetadata(ctx, key)
			switch {
			case err == nil:
				if err := visit(index, key, raw); err != nil {
					return err
				}
			case !errors.Is(err, store.ErrKeyNotFound):
				return errors.WithStack(err)
			}
		}
		if end == applied {
			break
		}
		index = end + 1
	}
	return nil
}

// Skip aligned ranges of absent big-endian receipt keys. Ordinary lease
// renewals and no-ops leave no receipt, even across very large index gaps.
func emptyReceiptBlock(ctx context.Context, rows BootstrapMetadataReader, key []byte, index, applied uint64) (uint64, error) {
	scanner, ok := rows.(interface {
		HasRaftControlMetadataPrefix(context.Context, []byte) (bool, error)
	})
	if !ok && applied-index >= 256 {
		return 0, errors.Wrap(ErrTSODurableBacking, "receipt prefix lookup unavailable")
	}
	if !ok {
		return index, nil
	}
	for width := 7; width > 0; width-- {
		const bitsPerByte = 8
		mask := uint64(1)<<(bitsPerByte*width) - 1
		if index&mask != 0 || mask > applied-index {
			continue
		}
		found, err := scanner.HasRaftControlMetadataPrefix(ctx, key[:len(key)-width])
		if err != nil {
			return 0, errors.WithStack(err)
		}
		if !found {
			return index + mask, nil
		}
	}
	return index, nil
}

func (r retainedTSOControl) validateReceipts(ctx context.Context, rows, retained BootstrapMetadataReader, id raftbootstrap.Identity, applied, term uint64) error {
	if id == (raftbootstrap.Identity{}) {
		return nil
	}
	if err := validateTSOReceiptCut(ctx, rows, id, applied); err != nil {
		return err
	}
	prefix, err := bootstrapActivationMetadataKey(store.RaftControlReceiptKeyPrefix, id)
	if err != nil {
		return err
	}
	if err := walkTSOReceipts(ctx, rows, prefix, 0, applied, func(index uint64, _ []byte, raw []byte) error {
		return validateTSOReceipt(raw, id, index, applied, term)
	}); err != nil {
		return err
	}
	if r.policy.ActivationIndex == 0 {
		return nil
	}
	return walkTSOReceipts(ctx, retained, prefix, r.policy.ActivationIndex, r.applied, func(index uint64, key, raw []byte) error {
		got, err := rows.ReadRaftControlMetadata(ctx, key)
		if err != nil || !bytes.Equal(got, raw) {
			return errors.Wrapf(errors.Join(ErrTSODurableBacking, err), "received TSO receipt differs at index %d", index)
		}
		return nil
	})
}

// Receipt indices are fixed-width, big-endian suffixes. At the first byte
// where an index differs from the cut, a larger byte covers an entire future
// subtree. This bounds the number of prefix seeks independently of the index gap.
func validateTSOReceiptCut(ctx context.Context, rows BootstrapMetadataReader, id raftbootstrap.Identity, applied uint64) error {
	if id == (raftbootstrap.Identity{}) || applied == math.MaxUint64 {
		return nil
	}
	prefix, err := bootstrapActivationMetadataKey(store.RaftControlReceiptKeyPrefix, id)
	if err != nil {
		return err
	}
	scanner, ok := rows.(interface {
		HasRaftControlMetadataPrefix(context.Context, []byte) (bool, error)
	})
	if !ok {
		return errors.Wrap(ErrTSODurableBacking, "receipt prefix lookup unavailable")
	}
	key := binary.BigEndian.AppendUint64(prefix, applied)
	for i := len(key) - 1; i >= len(prefix); i-- {
		for key[i] != math.MaxUint8 {
			key[i]++
			found, err := scanner.HasRaftControlMetadataPrefix(ctx, key[:i+1])
			if err != nil || found {
				return errors.Wrapf(errors.Join(ErrTSODurableBacking, err), "received TSO receipt beyond applied index %d", applied)
			}
		}
	}
	return nil
}

// Both codecs validate their full wire representation. Bind the decoded entry
// to its key and, when available, the Raft term at that exact index.
func validateTSOReceipt(raw []byte, id raftbootstrap.Identity, index, cut, term uint64) error {
	guarded, err := raftbootstrap.ParseGuardedReceipt(raw)
	entry := guarded.Entry
	if err != nil {
		activation, err := raftbootstrap.ParseActivationReceipt(raw)
		if err != nil {
			return errors.Join(ErrTSODurableBacking, err)
		}
		entry = activation.Entry
	}
	if entry.Index != index || entry.Cluster != id.Cluster || entry.Group != id.Group {
		return errors.Wrap(ErrTSODurableBacking, "received TSO receipt differs from its key")
	}
	if index == cut && term != 0 && entry.Term != term {
		return errors.Wrap(ErrTSODurableBacking, "received TSO receipt term differs from selected snapshot term")
	}
	return nil
}

// SetSnapshotInspectionDirectory binds restore work to the native group owner before use.
func (f *GuardedTSOStateMachine) SetSnapshotInspectionDirectory(dir string) {
	f.snapshotInspectionDir = dir
}

// SetSnapshotInspectionCipher supplies the recovery decryption keys of the backing.
func (f *GuardedTSOStateMachine) SetSnapshotInspectionCipher(cipher *encryption.Cipher) {
	f.snapshotInspectionCipher = cipher
}

// Inspect while the retained database is still readable. The private file
// supplies identical bytes to inspection and staged installation, even when
// the inbound stream cannot seek. Startup reclaims it with the inspection DB.
func restoreTSOReceiptChecked(group string, cipher *encryption.Cipher, body io.Reader, inspect func(uint64, BootstrapMetadataReader) error, install func(io.Reader) error) (retErr error) {
	if group == "" {
		group = os.TempDir()
	}
	work, err := newCheckpointWork(group)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, work.close()) }()
	file, err := work.dir.OpenFile("body", os.O_CREATE|os.O_EXCL|os.O_RDWR, inspectionLeaseMode)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { retErr = errors.Join(retErr, file.Close()) }()
	if err := inspectTSOReceipts(filepath.Join(work.dir.Name(), "fsm.db"), cipher, io.TeeReader(body, file), inspect); err != nil {
		return err
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return errors.WithStack(err)
	}
	return install(file)
}

func inspectTSOReceipts(dir string, cipher *encryption.Cipher, body io.Reader, inspect func(uint64, BootstrapMetadataReader) error) (retErr error) {
	st, err := store.NewPebbleStore(dir, store.WithRecoveryDecryption(cipher))
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { retErr = errors.Join(retErr, st.Close()) }()
	if err := st.Restore(body); err != nil {
		return errors.WithStack(err)
	}
	rows, ok := st.(interface {
		BootstrapMetadataReader
		durableBootstrapIndex
	})
	if !ok {
		return errors.WithStack(ErrTSODurableBacking)
	}
	applied, present, err := rows.LastAppliedIndex()
	if err != nil || !present {
		return errors.Join(ErrTSODurableBacking, err)
	}
	return inspect(applied, rows)
}
