package kv

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const stagedPrepareHistoryPageBytes = 1 << 20

// InspectPrepareEvidence must follow an applied leader fence. The durable
// timestamp floor prevents creation of old locks during the paged scan.
func InspectPrepareEvidence(ctx context.Context, st store.MVCCStore, floor uint64) (enabled, unproven bool, fencedFloor uint64, err error) {
	if generations, ok := st.(interface{ SnapshotReadGeneration() (uint64, bool) }); ok {
		generation, stable := generations.SnapshotReadGeneration()
		if !stable {
			return false, false, 0, errors.WithStack(ErrTSOPhaseDActivationPending)
		}
		defer func() {
			if current, stable := generations.SnapshotReadGeneration(); err == nil && (!stable || generation != current) {
				enabled, unproven, fencedFloor = false, false, 0
				err = errors.Wrap(ErrTSOPhaseDActivationPending, "prepare evidence store restored during inspection")
			}
		}()
	}
	return inspectPrepareEvidenceAtFloor(ctx, st, floor)
}

func inspectPrepareEvidenceAtFloor(ctx context.Context, st store.MVCCStore, floor uint64) (enabled, unproven bool, fencedFloor uint64, err error) {
	enabled, err = PrepareEvidenceEnabled(ctx, st)
	if err != nil {
		return false, false, 0, err
	}
	fencedFloor, err = readPrepareEvidenceFenceFloor(ctx, st)
	if err != nil {
		return false, false, 0, err
	}
	if !enabled || fencedFloor < floor {
		return enabled, false, fencedFloor, nil
	}
	scan := prepareDrainScan{maxStartTS: floor}
	if floor == 0 {
		scan.maxStartTS = ^uint64(0)
		scan.history, err = PrefixCommitTSFenceEnabled(ctx, st)
		if err != nil {
			return enabled, false, fencedFloor, err
		}
	}
	for !scan.done {
		unproven, err = scan.step(ctx, st)
		if err != nil || unproven {
			return enabled, unproven, fencedFloor, err
		}
	}
	return enabled, false, fencedFloor, nil
}

// prepareDrainScan is a cursor over one applied replica generation. Callers
// retaining it across operations must abandon it if the authority or store
// generation changes. Each step consumes at most one store page.
type prepareDrainScan struct {
	maxStartTS uint64
	history    bool
	ordinary   bool
	done       bool
	cursor     []byte
}

func (s *prepareDrainScan) step(ctx context.Context, st store.MVCCStore) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, errors.WithStack(err)
	}
	if s.done {
		return false, nil
	}
	if !s.history {
		return s.stepVisible(ctx, st)
	}
	if !s.ordinary {
		return s.stepHistory(ctx, st)
	}
	scanner, ok := st.(preparePhysicalLockScanner)
	if !ok {
		return s.stepVisible(ctx, st)
	}
	return s.stepOrdinaryHistory(ctx, scanner)
}

type preparePhysicalLockScanner interface {
	ScanV4TxnLocks(context.Context, []byte, int) ([]*store.KVPair, []byte, error)
}

func (s *prepareDrainScan) stepOrdinaryHistory(ctx context.Context, scanner preparePhysicalLockScanner) (bool, error) {
	rows, next, err := scanner.ScanV4TxnLocks(ctx, s.cursor, txnLockBatchScanPageSize)
	if err != nil {
		return false, errors.WithStack(err)
	}
	unproven, err := s.inspectRows(ctx, rows)
	if err != nil || unproven {
		return unproven, err
	}
	if len(next) == 0 {
		s.advancePass()
	} else {
		s.cursor = bytes.Clone(next)
	}
	return false, nil
}

// Promotion moves a staged lock into the ordinary namespace. The ordinary
// pass starts only after the entire staged pass has finished.
func (s *prepareDrainScan) advancePass() {
	s.cursor = nil
	if s.ordinary {
		s.done = true
	}
	s.ordinary = true
}

func (s *prepareDrainScan) stepHistory(ctx context.Context, st store.MVCCStore) (bool, error) {
	prefix := distribution.MigrationStagedDataScanPrefix()
	page, err := st.ExportVersions(ctx, store.ExportVersionsOptions{
		StartKey:        prefix,
		EndKey:          store.PrefixScanEnd(prefix),
		Cursor:          bytes.Clone(s.cursor),
		MaxVersions:     txnLockBatchScanPageSize,
		MaxBytes:        stagedPrepareHistoryPageBytes,
		MaxScannedBytes: stagedPrepareHistoryPageBytes,
		AcceptKey: func(key []byte) bool {
			_, raw, staged := distribution.MigrationStagedDataKeyParts(key)
			return staged && bytes.HasPrefix(raw, txnLockPrefixBytes)
		},
	})
	if err != nil {
		return false, errors.WithStack(err)
	}
	unproven, err := unprovenStagedPrepareHistory(ctx, page.Versions)
	if err != nil || unproven {
		return unproven, err
	}
	if page.Done {
		s.advancePass()
		return false, nil
	}
	if len(page.NextCursor) == 0 || bytes.Equal(page.NextCursor, s.cursor) {
		return false, errors.Wrap(store.ErrInvalidExportCursor, "staged prepare inspection cursor did not advance")
	}
	s.cursor = bytes.Clone(page.NextCursor)
	return false, nil
}

func (s *prepareDrainScan) stepVisible(ctx context.Context, st store.MVCCStore) (bool, error) {
	prefix := txnLockPrefixBytes
	if !s.ordinary {
		prefix = distribution.MigrationStagedDataScanPrefix()
	}
	start := s.cursor
	if len(start) == 0 {
		start = prefix
	}
	rows, err := st.ScanAt(ctx, start, store.PrefixScanEnd(prefix), txnLockBatchScanPageSize, ^uint64(0))
	if err != nil {
		return false, errors.WithStack(err)
	}
	if len(rows) == 0 {
		s.advancePass()
		return false, nil
	}
	blocked, err := s.inspectRows(ctx, rows)
	if err != nil || blocked {
		return blocked, err
	}
	s.cursor = nextScanCursor(rows[len(rows)-1].Key)
	return false, nil
}

func (s *prepareDrainScan) inspectRows(ctx context.Context, rows []*store.KVPair) (bool, error) {
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return false, errors.WithStack(err)
		}
		blocked, err := unprovenPrepareEvidenceRow(row.Key, row.Value, s.maxStartTS)
		if err != nil || blocked {
			return blocked, err
		}
	}
	return false, nil
}

func unprovenStagedPrepareHistory(ctx context.Context, versions []store.MVCCVersion) (bool, error) {
	for _, version := range versions {
		if err := ctx.Err(); err != nil {
			return false, errors.WithStack(err)
		}
		if version.Tombstone {
			continue
		}
		unproven, err := unprovenPrepareEvidenceRow(version.Key, version.Value, ^uint64(0))
		if err != nil || unproven {
			return unproven, err
		}
	}
	return false, nil
}

func readPrepareEvidenceFenceFloor(ctx context.Context, st store.MVCCStore) (uint64, error) {
	value, err := st.GetAt(store.WithInternalControlRead(ctx, prepareEvidenceTimestampFloorKey), prepareEvidenceTimestampFloorKey, ^uint64(0))
	if errors.Is(err, store.ErrKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if len(value) != backupTimestampFloorValueSize {
		return 0, errors.Wrap(ErrTxnInvalidMeta, "invalid prepare admission fence")
	}
	return binary.BigEndian.Uint64(value), nil
}

func unprovenPrepareEvidenceRow(key, value []byte, floor uint64) (bool, error) {
	if _, raw, staged := distribution.MigrationStagedDataKeyParts(key); staged {
		key = raw
	}
	if !bytes.HasPrefix(key, txnLockPrefixBytes) {
		return false, nil
	}
	lock, err := decodeTxnLock(value)
	if err != nil {
		return false, errors.Wrap(err, "inspect prepare evidence lock")
	}
	return lock.StartTS <= floor && lock.CommitTS == 0, nil
}
