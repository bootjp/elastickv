package kv

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const tsoControlSnapshotMagic = "EKVTSO06"

// WithPrivateTSOReplay opens an isolated control store under an inspection
// lease. Startup can reclaim it after interruption using the same ownership
// checks as for other pinned-body inspections.
func WithPrivateTSOReplay(group string, options []store.PebbleStoreOption, replay func(store.MVCCStore) error) (err error) {
	work, err := newCheckpointWork(group)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, work.close()) }()
	dir := work.dir.Name()
	st, err := store.NewPebbleStore(filepath.Join(dir, "tso-control.db"), options...)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, st.Close()) }()
	return replay(st)
}

// RestoreTSOControlBacking restores an exclusively owned backing during cold
// recovery. Load its retained floor without publishing to the shared HLC.
func RestoreTSOControlBacking(backing TSODurableBacking, index uint64, r io.Reader) error {
	if index == 0 {
		return errors.WithStack(ErrTSODurableBacking)
	}
	f, err := NewDurableTSOStateMachine(nil, backing)
	if err != nil {
		return err
	}
	return f.restoreControlSnapshot(index, r, raftbootstrap.Identity{})
}

// RestoreAt validates a protected control image against the native snapshot
// index before the backing can replace its live scalar and control rows.
func (f *GuardedTSOStateMachine) RestoreAt(index uint64, r io.Reader) error {
	if index == 0 {
		return errors.WithStack(ErrTSODurableBacking)
	}
	return f.restoreControlSnapshot(index, r, f.identity)
}

func (f *GuardedTSOStateMachine) Restore(r io.Reader) error {
	return f.restoreControlSnapshot(0, r, f.identity)
}

// InitializeLegacyControl imports the selected legacy snapshot during the
// explicitly authorized first enablement, before admission opens. The native
// owner supplies its verified snapshot index and baseline metadata recipe.
// Ordinary Restore never silently downgrades a backed group to legacy state.
func (f *TSOStateMachine) InitializeLegacyControl(ctx context.Context, index, configuration uint64, r io.Reader, stage TSOControlStage) error {
	if f == nil || f.backing == nil || index == 0 || configuration > index {
		return errors.WithStack(ErrTSODurableBacking)
	}
	f.controlMu.Lock()
	defer f.controlMu.Unlock()
	_, err := f.backing.ReadRaftControlMetadata(ctx, []byte(tsoControlStateKey))
	if !errors.Is(err, store.ErrKeyNotFound) {
		return errors.Join(ErrTSODurableBacking, err)
	}
	candidate := NewTSOStateMachine(nil)
	if err := candidate.Restore(r); err != nil {
		return err
	}
	return f.commitControlState(ctx, index, candidate, configuration, stage)
}

type tsoControlSnapshot struct{ store.Snapshot }

func (s *tsoControlSnapshot) WriteTo(w io.Writer) (int64, error) {
	if w == nil {
		return 0, errors.New("tso control snapshot: nil writer")
	}
	n, err := io.WriteString(w, tsoControlSnapshotMagic)
	if err != nil {
		return int64(n), errors.WithStack(err)
	}
	if n != len(tsoControlSnapshotMagic) {
		return int64(n), errors.WithStack(io.ErrShortWrite)
	}
	m, err := s.Snapshot.WriteTo(w)
	return int64(n) + m, errors.WithStack(err)
}

func (f *TSOStateMachine) controlSnapshot() (raftengine.Snapshot, error) {
	f.controlMu.Lock()
	defer f.controlMu.Unlock()
	if _, err := f.backing.ReadRaftControlMetadata(context.Background(), []byte(tsoControlStateKey)); err != nil {
		return nil, errors.Wrap(err, "snapshot tso control scalars")
	}
	return f.captureControlBacking()
}

// CaptureOwnerSnapshotAt checkpoints committed no-ops at the native owner's
// applied cut before freezing the rows. The owner serializes this callback
// with apply; the scalar row and backing marker must already agree.
func (f *GuardedTSOStateMachine) CaptureOwnerSnapshotAt(index uint64) (raftengine.Snapshot, error) {
	f.controlMu.Lock()
	defer f.controlMu.Unlock()
	reader, ok := f.backing.(raftengine.AppliedIndexReader)
	if !ok {
		return nil, errors.WithStack(ErrTSODurableBacking)
	}
	ctx := context.Background()
	raw, err := f.backing.ReadRaftControlMetadata(ctx, []byte(tsoControlStateKey))
	if err != nil {
		return nil, errors.WithStack(err)
	}
	state, scalar, configuration, err := decodeTSOControlState(raw)
	if err != nil {
		return nil, err
	}
	applied, present, err := reader.LastAppliedIndex()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !present || applied != scalar || applied > index {
		return nil, errors.Wrapf(ErrTSODurableBacking, "capture index %d with marker %d and scalar index %d", index, applied, scalar)
	}
	if applied < index {
		if err := f.commitControlState(ctx, index, state, configuration, nil); err != nil {
			return nil, err
		}
	}
	return f.captureControlBacking()
}

func (f *TSOStateMachine) captureControlBacking() (raftengine.Snapshot, error) {
	snapshot, err := f.backing.Snapshot()
	if err != nil {
		return nil, errors.Wrap(err, "capture tso control snapshot")
	}
	return &tsoControlSnapshot{Snapshot: snapshot}, nil
}

// restoreControlSnapshot replaces the complete scalar/control image, never a
// monotonic merge with a newer retained DB. Native recovery must still verify
// manifest/ConfState/selected WAL provenance before reopening admission or skip.
func (f *TSOStateMachine) restoreControlSnapshot(selected uint64, r io.Reader, id raftbootstrap.Identity) error {
	if r == nil {
		return errors.WithStack(ErrTSODurableBacking)
	}
	f.controlMu.Lock()
	defer f.controlMu.Unlock()
	if err := ReadTSOControlSnapshotHeader(r); err != nil {
		return err
	}
	body := bufio.NewReader(r)
	if err := store.ValidateControlSnapshotFormat(body); err != nil {
		return errors.Join(ErrTSODurableBacking, err)
	}
	var state *TSOStateMachine
	var configuration uint64
	ctx := context.Background()
	retained, err := readRetainedTSOControl(ctx, f.backing, id)
	if err != nil {
		return err
	}
	install := func(body io.Reader) error {
		err := f.backing.RestoreRaftControlSnapshot(ctx, body, func(applied uint64, read func([]byte) ([]byte, error)) error {
			var err error
			state, configuration, err = decodeReceivedTSOControl(selected, applied, read, id, retained)
			if err != nil {
				return err
			}
			return f.validateReceivedTSOBarrier(state)
		})
		if err != nil {
			return errors.WithStack(err)
		}
		f.publishControlState(state, configuration)
		return nil
	}
	if id == (raftbootstrap.Identity{}) {
		err = install(body)
	} else {
		err = restoreTSOReceiptChecked(f.snapshotInspectionDir, f.snapshotInspectionCipher, body, func(applied uint64, rows BootstrapMetadataReader) error {
			return retained.validateReceipts(ctx, rows, f.backing, id, applied, 0)
		}, install)
	}
	if err != nil {
		return errors.Wrap(err, "restore tso control snapshot")
	}
	return nil
}

type stagedTSORows func([]byte) ([]byte, error)

func (read stagedTSORows) ReadRaftControlMetadata(_ context.Context, key []byte) ([]byte, error) {
	return read(key)
}

func decodeReceivedTSOControl(selected, applied uint64, read stagedTSORows, id raftbootstrap.Identity, retained retainedTSOControl) (*TSOStateMachine, uint64, error) {
	if applied < selected {
		return nil, 0, errors.Wrapf(ErrTSODurableBacking, "restored TSO applied index %d precedes selected snapshot index %d; recapture on the sender at its committed applied cut", applied, selected)
	}
	if selected != 0 && applied != selected {
		return nil, 0, errors.Wrapf(ErrTSODurableBacking, "restored TSO applied index %d differs from selected snapshot index %d", applied, selected)
	}
	raw, err := read([]byte(tsoControlStateKey))
	if err != nil {
		return nil, 0, err
	}
	state, scalarIndex, configuration, err := decodeTSOControlState(raw)
	if err != nil {
		return nil, 0, err
	}
	if scalarIndex != applied {
		return nil, 0, errors.Wrap(ErrTSODurableBacking, "restored TSO scalar index differs from the applied marker")
	}
	if id != (raftbootstrap.Identity{}) {
		if err := validateTSOImageConfiguration(read, id, applied, configuration, state, retained.policy); err != nil {
			return nil, 0, err
		}
	}
	return state, configuration, nil
}

func validateTSOImageConfiguration(rows BootstrapMetadataReader, id raftbootstrap.Identity, applied, configuration uint64, state *TSOStateMachine, floor raftbootstrap.PolicyRecord) error {
	ctx := context.Background()
	p, err := readAppliedBootstrapPolicy(ctx, rows, id, applied)
	switch {
	case errors.Is(err, store.ErrKeyNotFound):
		if floor.ActivationIndex != 0 {
			return errors.Wrap(ErrTSODurableBacking, "prepared snapshot would erase activated TSO policy")
		}
		prepared, err := ReadPreparedBootstrapActivation(ctx, rows, id)
		if err != nil {
			return err
		}
		return state.ValidatePreparedScalars(prepared.Probe.BaselineContext, applied, configuration)
	case err != nil:
		return err
	}
	if configuration != p.LastConfigurationIndex {
		return errors.Wrapf(ErrTSODurableBacking, "scalar configuration index %d differs from policy configuration %d", configuration, p.LastConfigurationIndex)
	}
	// An active v2 candidate may supply preparation missing from a damaged
	// predecessor. Preflight binds its presence and digest to the selected WAL.
	_, err = ReadPreparedBootstrapActivation(ctx, rows, id)
	if err != nil && !errors.Is(err, store.ErrKeyNotFound) {
		return err
	}
	return validateRetainedTSOPolicy(floor, p)
}

func validateRetainedTSOPolicy(floor, p raftbootstrap.PolicyRecord) error {
	if floor.ActivationIndex == 0 {
		return nil
	}
	if floor.BaselineDigest != p.BaselineDigest || p.ActivationIndex != floor.ActivationIndex || p.Generation < floor.Generation {
		return errors.Wrap(errors.Join(ErrTSODurableBacking, raftbootstrap.ErrInconsistent), "received TSO policy conflicts with retained policy")
	}
	if p.LastConfigurationIndex < floor.LastConfigurationIndex {
		return errors.Wrap(errors.Join(ErrTSODurableBacking, raftbootstrap.ErrInconsistent), "received TSO configuration index regressed")
	}
	if p.LastConfigurationIndex == floor.LastConfigurationIndex {
		want, err := raftbootstrap.ConfigurationDigest(floor.Configuration)
		if err != nil {
			return errors.WithStack(err)
		}
		got, err := raftbootstrap.ConfigurationDigest(p.Configuration)
		if err != nil || got != want {
			return errors.Wrap(errors.Join(ErrTSODurableBacking, raftbootstrap.ErrInconsistent, err), "received TSO configuration differs at retained configuration index")
		}
	}
	return nil
}

// ValidatePreparedScalars permits later no-op cuts while binding the complete
// scalar state, including the physical lease ceiling, to the signed baseline.
func (f *TSOStateMachine) ValidatePreparedScalars(probe raftbootstrap.BaselineContext, applied, configuration uint64) error {
	baseline, err := f.ScalarBaseline(applied, configuration)
	if err != nil || probe.CommitIndex > applied || probe.Watermark != baseline.Watermark ||
		probe.Configuration.Index != configuration || probe.DataDigest != baseline.DataDigest {
		return errors.Wrap(ErrTSODurableBacking, "prepared TSO scalars differ from signed preparation")
	}
	return nil
}

// ValidateReceivedTSOControl compares the pinned body with the durable scalar
// row before WAL selection. All retained barriers come from one applied batch.
func ValidateReceivedTSOControl(ctx context.Context, id raftbootstrap.Identity, selected, applied uint64, rows, retained BootstrapMetadataReader) error {
	return validateReceivedTSOControl(ctx, id, selected, 0, applied, rows, retained)
}

// ValidateReceivedTSOControlAtTerm also binds any receipt at the cut to the selected Raft term.
func ValidateReceivedTSOControlAtTerm(ctx context.Context, id raftbootstrap.Identity, selected, term, applied uint64, rows, retained BootstrapMetadataReader) error {
	if term == 0 {
		return errors.Wrap(ErrTSODurableBacking, "missing selected snapshot term")
	}
	return validateReceivedTSOControl(ctx, id, selected, term, applied, rows, retained)
}

func validateReceivedTSOControl(ctx context.Context, id raftbootstrap.Identity, selected, term, applied uint64, rows, retained BootstrapMetadataReader) error {
	control, err := readRetainedTSOControl(ctx, retained, id)
	if err != nil {
		return err
	}
	state, _, err := decodeReceivedTSOControl(selected, applied, func(k []byte) ([]byte, error) {
		return rows.ReadRaftControlMetadata(ctx, k)
	}, id, control)
	if err != nil {
		return err
	}
	if err := control.validateReceipts(ctx, rows, retained, id, applied, term); err != nil {
		return err
	}
	raw, err := retained.ReadRaftControlMetadata(ctx, []byte(tsoControlStateKey))
	if err != nil {
		return errors.Wrap(err, "read retained TSO scalars")
	}
	current, _, _, err := decodeTSOControlState(raw)
	if err != nil {
		return err
	}
	return current.validateReceivedTSOBarrier(state)
}

func (f *TSOStateMachine) validateReceivedTSOBarrier(state *TSOStateMachine) error {
	if current := f.ceilingMs.Load(); state.ceilingMs.Load() < current {
		return errors.Wrapf(ErrTSODurableBacking, "received physical ceiling %d below retained ceiling %d", state.ceilingMs.Load(), current)
	}
	if current := f.AllocationFloor(); state.AllocationFloor() < current {
		return errors.Wrapf(ErrTSODurableBacking, "received allocation floor %d below live floor %d", state.AllocationFloor(), current)
	}
	if f.CutoverActive() && !state.CutoverActive() {
		return errors.Wrap(ErrTSODurableBacking, "received image clears durable cutover")
	}
	if floor := f.PrepareEvidenceProtocolFloor(); floor != 0 && state.PrepareEvidenceProtocolFloor() != floor {
		return errors.Wrapf(ErrTSODurableBacking, "received prepare-evidence floor %d differs from retained floor %d", state.PrepareEvidenceProtocolFloor(), floor)
	}
	if f.PhaseDActive() && !state.PhaseDActive() {
		return errors.Wrap(ErrTSODurableBacking, "received image clears active Phase D")
	}
	if err := f.validateSnapshotActivation(state.PhaseDActive(), state.PhaseDFloor()); err != nil {
		return errors.Join(ErrTSODurableBacking, err)
	}
	return nil
}

func ReadTSOControlSnapshotHeader(r io.Reader) error {
	var magic [len(tsoControlSnapshotMagic)]byte
	if _, err := io.ReadFull(r, magic[:]); err != nil {
		return errors.WithStack(err)
	}
	if !bytes.Equal(magic[:], []byte(tsoControlSnapshotMagic)) {
		return errors.Wrap(ErrTSODurableBacking, "backed TSO requires complete control snapshot")
	}
	return nil
}
