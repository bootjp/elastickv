package kv

import (
	"context"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var ErrBackupApply = errors.New("backup fsm apply failed")
var ErrBackupTimestampFenced = errors.New("backup timestamp fence rejects stale write")

// ErrBackupSnapshotBlocked refuses an FSM snapshot while a backup pin is open.
// It is marked with raftengine.ErrSnapshotDeferred so the engine treats the
// refusal as "not now" and skips this snapshot round: without the mark the
// engine's run loop takes any Snapshot error as fatal and terminates the
// replica, so ordinary writes during a long backup would kill replicas instead
// of merely postponing compaction.
var ErrBackupSnapshotBlocked = errors.Wrap(
	raftengine.ErrSnapshotDeferred,
	"active backup pin blocks fsm snapshot",
)

var backupTimestampFloorKey = []byte(txnBackupPrefix + "timestamp_floor")

const backupTimestampFloorValueSize = 8

func (f *kvFSM) applyBackup(data []byte) any {
	return f.volatileApply().applyBackup(data)
}

func (f volatileApply) applyBackup(data []byte) any {
	if result, handled := f.applyPrepareEvidenceBackup(data); handled {
		return result
	}
	if f.replicatedPins != nil && f.replicatedPins.snapshot().Pins.Epoch != 0 {
		return errors.Wrap(ErrInvalidBackupPin, "legacy backup command rejected after epoch activation")
	}
	if f.readTracker == nil {
		return haltErr(errors.Wrap(ErrBackupApply, "kv/fsm: backup entry arrived but no ActiveTimestampTracker is wired"))
	}
	entry, err := decodeBackupPayload(data)
	if err != nil {
		return haltErr(errors.Wrap(errors.Mark(err, ErrBackupApply), "kv/fsm: decode backup entry"))
	}
	err = f.applyDecodedBackup(entry)
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrInvalidBackupPin) || errors.Is(err, ErrTooManyActiveBackups) {
		return err
	}
	return haltErr(errors.Wrap(errors.Mark(err, ErrBackupApply), "kv/fsm: apply backup entry"))
}

func (f volatileApply) applyPrepareEvidenceBackup(data []byte) (any, bool) {
	if len(data) == 0 || !isPrepareEvidenceControlSubtype(data[0]) {
		return nil, false
	}
	entry, err := decodeBackupPayload(data)
	if err == nil {
		err = f.applyPrepareEvidenceControl(entry)
	}
	if err != nil {
		return haltErr(errors.Wrap(err, "apply prepare evidence fence")), true
	}
	return nil, true
}

func (f volatileApply) applyDecodedBackup(entry backupEntry) error {
	switch entry.subtype {
	case backupSubtypePin:
		err := f.readTracker.ApplyPinWithDeadlineForGroup(entry.pin.PinID, f.shardGroupID, entry.pin.ReadTS, entry.pin.Deadline)
		return f.applyBackupTimestampFence(entry.pin.ReadTS, err)
	case backupSubtypeExtend:
		return f.readTracker.ApplyExtendForGroup(entry.extend.PinID, f.shardGroupID, entry.extend.Deadline)
	case backupSubtypeRelease:
		f.readTracker.ReleaseBackupPinForGroup(entry.release.PinID, f.shardGroupID)
		return nil
	case backupSubtypeReserve:
		return f.readTracker.PinWithDeadline(entry.pin.PinID, entry.pin.ReadTS, entry.pin.Deadline)
	case backupSubtypeUnreserve:
		f.readTracker.ReleaseBackupPin(entry.release.PinID)
		return nil
	default:
		return ErrBackupWireSubtype
	}
}

func (f volatileApply) applyBackupTimestampFence(readTS uint64, applyErr error) error {
	if applyErr != nil {
		return applyErr
	}
	if err := f.persistBackupTimestampFloor(context.Background(), readTS); err != nil {
		return err
	}
	return f.observeBackupReadTimestamp(readTS, nil)
}

func (f *kvFSM) persistBackupTimestampFloor(ctx context.Context, readTS uint64) error {
	return f.volatileApply().persistBackupTimestampFloor(ctx, readTS)
}

func (f volatileApply) persistBackupTimestampFloor(ctx context.Context, readTS uint64) error {
	if readTS <= f.backupTimestampFloor.Load() {
		return nil
	}
	value := make([]byte, backupTimestampFloorValueSize)
	binary.BigEndian.PutUint64(value, readTS)
	err := f.store.ApplyMutationsRaftAt(ctx, []*store.KVPairMutation{{
		Op: store.OpTypePut, Key: backupTimestampFloorKey, Value: value,
	}}, nil, readTS, readTS, f.pendingApplyIdx)
	if err != nil {
		return errors.Wrap(err, "persist backup timestamp floor")
	}
	f.backupTimestampFloor.Store(readTS)
	return nil
}

func (f *kvFSM) reloadBackupTimestampFloor(ctx context.Context) error {
	if f == nil {
		return nil
	}
	return f.reloadBackupTimestampFloorFrom(ctx, f.store)
}

func (f *kvFSM) reloadBackupTimestampFloorFrom(ctx context.Context, source store.MVCCPointReader) error {
	if source == nil {
		return nil
	}
	if err := f.reloadMigrationConfigurationFrom(ctx, source); err != nil {
		return err
	}
	if err := f.reloadPrepareEvidenceFrom(ctx, source); err != nil {
		return err
	}
	if err := f.reloadCommitTSFenceFrom(ctx, source); err != nil {
		return err
	}
	value, err := source.GetAt(store.WithInternalControlRead(ctx, backupTimestampFloorKey), backupTimestampFloorKey, ^uint64(0))
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			f.backupTimestampFloor.Store(0)
			return nil
		}
		return errors.WithStack(err)
	}
	if len(value) != backupTimestampFloorValueSize {
		return errors.Wrapf(ErrBackupApply, "backup timestamp floor has %d bytes, want %d", len(value), backupTimestampFloorValueSize)
	}
	f.backupTimestampFloor.Store(binary.BigEndian.Uint64(value))
	return nil
}

func (f *kvFSM) verifyBackupTimestampFloor(r *pb.Request, commitTS uint64) error {
	floor := f.backupTimestampFloor.Load()
	if floor == 0 || commitTS > floor || r == nil {
		return nil
	}
	if r.IsTxn && (r.Phase == pb.Phase_COMMIT || r.Phase == pb.Phase_ABORT) {
		// A transaction prepared before the pin must remain resolvable. The
		// backup scanner resolves its existing lock or fails BeginBackup while
		// its primary remains pending; new PREPARE entries at this ts are fenced.
		return nil
	}
	return errors.Wrapf(ErrBackupTimestampFenced, "commit_ts %d is not above backup read_ts %d", commitTS, floor)
}

func (f *kvFSM) rejectSnapshotWithActiveBackupPin() error {
	if f == nil || f.readTracker == nil {
		return nil
	}
	if readTS := f.readTracker.OldestBackupForGroup(f.shardGroupID); readTS != 0 {
		return errors.Wrapf(ErrBackupSnapshotBlocked, "raft group %d has active backup read_ts %d", f.shardGroupID, readTS)
	}
	return nil
}

func (f *kvFSM) observeBackupReadTimestamp(readTS uint64, applyErr error) error {
	if applyErr == nil && f.hlc != nil {
		// The pin entry is also the per-group timestamp barrier. Once it
		// applies, later writes on this replica must issue above read_ts.
		f.hlc.Observe(readTS)
	}
	return applyErr
}
