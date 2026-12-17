package store

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"slices"
	"sort"
	"sync"

	"github.com/cockroachdb/errors"
	"github.com/emirpasic/gods/maps/treemap"
)

// VersionedValue represents a single committed version in MVCC storage.
type VersionedValue struct {
	TS            uint64
	Value         []byte
	Tombstone     bool
	ExpireAt      uint64 // HLC timestamp; 0 means no TTL
	adoptionEpoch uint64
}

const (
	mvccSnapshotVersionV1  = uint32(1)
	mvccSnapshotVersionV2  = uint32(2)
	mvccSnapshotVersionV3  = uint32(3)
	mvccSnapshotVersionV4  = uint32(4)
	mvccSnapshotVersionV5  = uint32(5)
	mvccSnapshotVersionV6  = uint32(6)
	mvccSnapshotVersionV7  = uint32(7)
	mvccSnapshotVersionV8  = uint32(8)
	mvccSnapshotVersionV9  = uint32(9)
	mvccSnapshotVersionV10 = uint32(10)
	mvccSnapshotVersionV11 = uint32(11)
	maxSnapshotKeySize     = 1 << 20 // 1 MiB per logical key
	// maxSnapshotInternalKeyEnvelope reserves snapshot headroom for internal
	// stored-key envelopes such as migration staging. Logical source keys keep
	// the full maxSnapshotKeySize budget so existing snapshot-valid rows remain
	// migratable.
	maxSnapshotInternalKeyEnvelope = 32
	maxSnapshotStoredKeySize       = maxSnapshotKeySize + maxSnapshotInternalKeyEnvelope

	// MaxSnapshotKeySize is the largest logical/source key size guaranteed to
	// round-trip through snapshots.
	MaxSnapshotKeySize = maxSnapshotKeySize
	// MaxSnapshotInternalKeyEnvelope is the stored-key envelope headroom
	// snapshots reserve for internal namespaces.
	MaxSnapshotInternalKeyEnvelope = maxSnapshotInternalKeyEnvelope
	// MaxSnapshotStoredKeySize is the largest physical stored key a snapshot can
	// carry after adding a bounded internal envelope to a logical key.
	MaxSnapshotStoredKeySize = maxSnapshotStoredKeySize
	maxSnapshotVersionCount  = 1 << 20 // 1M versions per key
)

// maxSnapshotValueSize caps the allowed size of a single value during streaming
// snapshot restore and write paths to prevent OOM from malformed or adversarial
// snapshots. Declared as a var so tests can temporarily lower the limit without
// allocating hundreds of MiB.
var maxSnapshotValueSize = 256 << 20 // 256 MiB

var mvccSnapshotMagic = [8]byte{'E', 'K', 'V', 'M', 'V', 'C', 'C', '2'}

type compactEntry struct {
	key []byte
}

func byteSliceComparator(a, b any) int {
	ab, okA := a.([]byte)
	bb, okB := b.([]byte)
	switch {
	case okA && okB:
		return bytes.Compare(ab, bb)
	case okA:
		return 1
	case okB:
		return -1
	default:
		return 0
	}
}

// mvccStore is an in-memory MVCC implementation backed by a treemap for
// deterministic iteration order and range scans.
type mvccStore struct {
	versionRetirement   versionRetirementState
	applyMu             sync.Mutex
	raftControl         map[string][]byte
	controlAppliedIndex uint64
	entryOverlay        map[string]memoryEntryValue
	controlOverlay      map[string]memoryControlValue
	readinessOverlay    map[uint64]TargetStagedReadinessState
	floorOverlay        map[uint64]uint64
	tree                *treemap.Map // key []byte -> []VersionedValue
	mtx                 sync.RWMutex
	log                 *slog.Logger
	lastCommitTS        uint64
	minRetainedTS       uint64
	migrationAcks       map[migrationAckID]migrationImportAck
	migrationHLCFloors  map[uint64]uint64
	migrationPromotions map[uint64]PromotionState
	migrationReadiness  map[uint64]TargetStagedReadinessState
	migrationRetired    map[uint64]struct{}
	migrationOwnership  []MigrationOwnershipState
	migrationPartitions MigrationOwnershipPartitionState
	migrationAdmission  migrationServingAdmissionIndex
	// migrationReadinessCache is the snapshot-order projection of
	// migrationReadiness; it is what the V4 trailer serialises.
	migrationReadinessCache []TargetStagedReadinessState
	// writeConflicts mirrors the per-(kind, key_prefix) counter from
	// the pebble-backed store so the in-memory implementation shows up
	// in the same Prometheus series (even if the counts are usually
	// zero because tests rarely race ApplyMutations).
	writeConflicts *writeConflictCounter
}

// LastCommitTS exposes the latest commit timestamp for read snapshot selection.
// It is intentionally not part of the public MVCCStore interface.
func (s *mvccStore) LastCommitTS() uint64 {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	return s.lastCommitTS
}

func (s *mvccStore) MinRetainedTS() uint64 {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	return s.minRetainedTS
}

func (s *mvccStore) SetMinRetainedTS(ts uint64) {
	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()
	if !s.historyHeldLocked() && ts > s.minRetainedTS {
		s.minRetainedTS = ts
	}
}

// The published hold cannot change while applyMu is held.
func (s *mvccStore) historyHeldLocked() bool {
	_, held := s.raftControl[string(mvccHistoryHoldKey)]
	return held
}

// MVCCStoreOption configures the MVCCStore.
type MVCCStoreOption func(*mvccStore)

// WithLogger sets a custom logger for the store.
func WithLogger(l *slog.Logger) MVCCStoreOption {
	return func(s *mvccStore) {
		s.log = l
	}
}

// NewMVCCStore creates a new MVCC-enabled in-memory store.
func NewMVCCStore(opts ...MVCCStoreOption) MVCCStore {
	return newMVCCStore(opts...)
}

func newMVCCStore(opts ...MVCCStoreOption) *mvccStore {
	s := &mvccStore{
		raftControl: make(map[string][]byte),
		tree:        treemap.NewWith(byteSliceComparator),
		log: slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			Level: slog.LevelWarn,
		})),
		migrationAcks:       make(map[migrationAckID]migrationImportAck),
		migrationHLCFloors:  make(map[uint64]uint64),
		migrationPromotions: make(map[uint64]PromotionState),
		migrationReadiness:  make(map[uint64]TargetStagedReadinessState),
		migrationRetired:    make(map[uint64]struct{}),
		writeConflicts:      newWriteConflictCounter(),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

var _ MVCCStore = (*mvccStore)(nil)
var _ RetentionController = (*mvccStore)(nil)

// ---- helpers guarded by caller locks ----

// versionUpperBound counts the prefix with TS <= ts.
func versionUpperBound(vs []VersionedValue, ts uint64) int {
	return sort.Search(len(vs), func(i int) bool { return vs[i].TS > ts })
}

func visibleValue(vs []VersionedValue, ts uint64) ([]byte, bool) {
	version := versionAt(vs, ts)
	if version == nil {
		return nil, false
	}
	return version.valueAt(ts)
}

func versionAt(vs []VersionedValue, ts uint64) *VersionedValue {
	// Reads at or just behind the head can skip the binary search.
	const tailChecks = 2
	for range tailChecks {
		if len(vs) == 0 {
			return nil
		}
		last := len(vs) - 1
		if vs[last].TS <= ts {
			return &vs[last]
		}
		vs = vs[:last]
	}
	n := versionUpperBound(vs, ts)
	if n == 0 {
		return nil
	}
	return &vs[n-1]
}

func (v *VersionedValue) valueAt(ts uint64) ([]byte, bool) {
	if v.Tombstone || (v.ExpireAt != 0 && v.ExpireAt <= ts) {
		return nil, false
	}
	return v.Value, true
}

func versionExistsAtOrBefore(vs []VersionedValue, ts uint64) bool {
	return len(vs) > 0 && vs[0].TS <= ts
}

func (s *mvccStore) putVersionLocked(key, value []byte, commitTS, expireAt uint64) {
	existing, _ := s.entryTreeGet(key)
	var versions []VersionedValue
	if existing != nil {
		versions, _ = existing.([]VersionedValue)
	}
	if s.entryOverlay != nil {
		versions = append([]VersionedValue(nil), versions...)
	}
	versions = insertVersionSorted(versions, VersionedValue{
		TS:        commitTS,
		Value:     bytes.Clone(value),
		Tombstone: false,
		ExpireAt:  expireAt,
	})
	s.entryTreePut(bytes.Clone(key), versions)
}

func (s *mvccStore) deleteVersionLocked(key []byte, commitTS uint64) {
	existing, _ := s.entryTreeGet(key)
	var versions []VersionedValue
	if existing != nil {
		versions, _ = existing.([]VersionedValue)
	}
	if s.entryOverlay != nil {
		versions = append([]VersionedValue(nil), versions...)
	}
	versions = insertVersionSorted(versions, VersionedValue{
		TS:        commitTS,
		Value:     nil,
		Tombstone: true,
		ExpireAt:  0,
	})
	s.entryTreePut(bytes.Clone(key), versions)
}

func insertVersionSorted(versions []VersionedValue, vv VersionedValue) []VersionedValue {
	// Keep versions sorted by TS ascending so lookups can assume max TS is last.
	if n := len(versions); n == 0 || versions[n-1].TS < vv.TS {
		return append(versions, vv)
	}
	i := sort.Search(len(versions), func(i int) bool { return versions[i].TS >= vv.TS })
	if i < len(versions) && versions[i].TS == vv.TS {
		// Idempotence: overwrite same timestamp.
		versions[i] = vv
		return versions
	}
	versions = append(versions, VersionedValue{})
	copy(versions[i+1:], versions[i:])
	versions[i] = vv
	return versions
}

func (s *mvccStore) PutAt(ctx context.Context, key []byte, value []byte, commitTS uint64, expireAt uint64) error {
	if err := validateControlVersionKey(key, commitTS); err != nil {
		return err
	}
	if err := validateValueSize(value); err != nil {
		return err
	}
	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()

	if err := s.versionRetirement.validateWrite(key, value, commitTS); err != nil {
		return err
	}
	commitTS = s.alignCommitTS(commitTS)
	s.putVersionLocked(key, value, commitTS, expireAt)
	if s.log.Enabled(ctx, slog.LevelInfo) {
		s.log.InfoContext(ctx, "put_at",
			slog.String("key", string(key)),
			slog.String("value", string(value)),
			slog.Uint64("commit_ts", commitTS),
		)
	}
	return nil
}

func (s *mvccStore) DeleteAt(ctx context.Context, key []byte, commitTS uint64) error {
	if err := validateControlVersionKey(key, commitTS); err != nil {
		return err
	}
	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()

	if err := s.versionRetirement.validateWrite(key, nil, commitTS); err != nil {
		return err
	}
	commitTS = s.alignCommitTS(commitTS)
	s.deleteVersionLocked(key, commitTS)
	if s.log.Enabled(ctx, slog.LevelInfo) {
		s.log.InfoContext(ctx, "delete_at",
			slog.String("key", string(key)),
			slog.Uint64("commit_ts", commitTS),
		)
	}
	return nil
}

func (s *mvccStore) readTS() uint64 {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	return s.lastCommitTS
}

func (s *mvccStore) alignCommitTS(commitTS uint64) uint64 {
	if commitTS > s.lastCommitTS {
		s.lastCommitTS = commitTS
	}
	return commitTS
}

func (s *mvccStore) latestVersionLocked(key []byte) (VersionedValue, bool) {
	v, ok := s.entryTreeGet(key)
	if !ok {
		return VersionedValue{}, false
	}
	vs, _ := v.([]VersionedValue)
	if len(vs) == 0 {
		return VersionedValue{}, false
	}
	return vs[len(vs)-1], true
}

func readTSCompacted(ts, minRetainedTS uint64) bool {
	return minRetainedTS != 0 && ts != 0 && ts != ^uint64(0) && ts < minRetainedTS
}

// ---- MVCCStore methods ----

func (s *mvccStore) GetAt(ctx context.Context, key []byte, ts uint64) ([]byte, error) {
	version, err := s.GetVersionAt(ctx, key, ts)
	return version.Value, err
}

func (s *mvccStore) GetVersionAt(ctx context.Context, key []byte, ts uint64) (VersionedValue, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.GetVersionAt(ctx, key, ts)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if readTSCompacted(ts, s.minRetainedTS) {
		return VersionedValue{}, ErrReadTSCompacted
	}

	v, ok := s.entryTreeGet(key)
	if !ok {
		return VersionedValue{}, ErrKeyNotFound
	}
	versions, _ := v.([]VersionedValue)
	version := versionAt(versions, ts)
	if version == nil {
		return VersionedValue{}, ErrKeyNotFound
	}
	retired, err := s.versionRetirement.retired(key, version.Value, version.TS, version.adoptionEpoch)
	if err != nil {
		return VersionedValue{}, err
	}
	if retired {
		return VersionedValue{}, ErrKeyNotFound
	}
	value, visible := version.valueAt(ts)
	if !visible {
		return VersionedValue{}, ErrKeyNotFound
	}
	result := *version
	result.Value = bytes.Clone(value)
	result.adoptionEpoch = 0
	return result, nil
}

func (s *mvccStore) ExistsAt(ctx context.Context, key []byte, ts uint64) (bool, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.ExistsAt(ctx, key, ts)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if readTSCompacted(ts, s.minRetainedTS) {
		return false, ErrReadTSCompacted
	}

	v, ok := s.entryTreeGet(key)
	if !ok {
		return false, nil
	}
	versions, _ := v.([]VersionedValue)
	_, visible, err := s.visibleRetainedValue(key, versions, ts)
	return visible, err
}

func (s *mvccStore) VersionExistsAtOrBefore(ctx context.Context, key []byte, ts uint64) (bool, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.VersionExistsAtOrBefore(ctx, key, ts)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if readTSCompacted(ts, s.minRetainedTS) {
		return false, ErrReadTSCompacted
	}

	v, ok := s.entryTreeGet(key)
	if !ok {
		return false, nil
	}
	versions, _ := v.([]VersionedValue)
	version := versionAt(versions, ts)
	if version == nil {
		return false, nil
	}
	retired, err := s.versionRetirement.retired(key, version.Value, version.TS, version.adoptionEpoch)
	return !retired, err
}

func computeScanCapHint(treeSize, limit int) int {
	capHint := boundedScanResultCapacity(limit)
	if treeSize < capHint {
		capHint = treeSize
	}
	if capHint < 0 {
		capHint = 0
	}
	return capHint
}

func (s *mvccStore) collectScanResults(ctx context.Context, it *treemap.Iterator, end []byte, limit, capHint int, ts uint64) ([]*KVPair, error) {
	result, _, err := s.collectScanResultsWithPhysicalLimit(ctx, it, end, limit, 0, capHint, ts)
	return result, err
}

func (s *mvccStore) collectScanResultsWithPhysicalLimit(ctx context.Context, it *treemap.Iterator, end []byte, limit, physicalLimit, capHint int, ts uint64) ([]*KVPair, bool, error) {
	result := make([]*KVPair, 0, capHint)
	visited := 0
	for ok := true; ok && len(result) < limit; ok = it.Next() {
		if err := ctx.Err(); err != nil {
			return nil, false, errors.WithStack(err)
		}
		k, keyOK := it.Key().([]byte)
		if !keyOK {
			continue
		}
		if end != nil && bytes.Compare(k, end) >= 0 {
			break
		}
		if physicalLimit > 0 && visited >= physicalLimit {
			return result, true, nil
		}
		visited++
		versions, _ := it.Value().([]VersionedValue)
		if err := s.appendMemoryScanKV(k, versions, ts, &result); err != nil {
			return nil, false, err
		}
	}
	return result, false, nil
}

func (s *mvccStore) collectScanKeys(ctx context.Context, it *treemap.Iterator, end []byte, limit, capHint int, ts uint64) ([][]byte, error) {
	result := make([][]byte, 0, capHint)
	for ok := true; ok && len(result) < limit; ok = it.Next() {
		if err := ctx.Err(); err != nil {
			return nil, errors.WithStack(err)
		}
		k, keyOK := it.Key().([]byte)
		if !keyOK {
			continue
		}
		if end != nil && bytes.Compare(k, end) >= 0 {
			break
		}
		versions, _ := it.Value().([]VersionedValue)
		_, visible, err := s.visibleRetainedValue(k, versions, ts)
		if err != nil {
			return nil, err
		}
		if !visible {
			continue
		}
		result = append(result, bytes.Clone(k))
	}
	return result, nil
}

func (s *mvccStore) ScanAt(ctx context.Context, start []byte, end []byte, limit int, ts uint64) ([]*KVPair, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.ScanAt(ctx, start, end, limit, ts)
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	if readTSCompacted(ts, s.minRetainedTS) {
		return nil, ErrReadTSCompacted
	}

	if limit <= 0 {
		return []*KVPair{}, nil
	}

	capHint := computeScanCapHint(s.tree.Size(), limit)
	it := s.entryTreeIterator()
	if !seekForwardIteratorStart(&it, start) {
		return make([]*KVPair, 0, capHint), nil
	}
	return s.collectScanResults(ctx, &it, end, limit, capHint, ts)
}

func (s *mvccStore) ScanAtPhysicalLimit(ctx context.Context, start []byte, end []byte, visibleLimit, physicalLimit int, ts uint64) ([]*KVPair, bool, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.ScanAtPhysicalLimit(ctx, start, end, visibleLimit, physicalLimit, ts)
	}
	if err := ctx.Err(); err != nil {
		return nil, false, errors.WithStack(err)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, false, errors.WithStack(err)
	}
	if readTSCompacted(ts, s.minRetainedTS) {
		return nil, false, ErrReadTSCompacted
	}
	if visibleLimit <= 0 || physicalLimit <= 0 {
		return []*KVPair{}, false, nil
	}

	capHint := computeScanCapHint(s.tree.Size(), visibleLimit)
	it := s.entryTreeIterator()
	if !seekForwardIteratorStart(&it, start) {
		return make([]*KVPair, 0, capHint), false, nil
	}
	return s.collectScanResultsWithPhysicalLimit(ctx, &it, end, visibleLimit, physicalLimit, capHint, ts)
}

func (s *mvccStore) ScanKeysAt(ctx context.Context, start []byte, end []byte, limit int, ts uint64) ([][]byte, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.ScanKeysAt(ctx, start, end, limit, ts)
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	if readTSCompacted(ts, s.minRetainedTS) {
		return nil, ErrReadTSCompacted
	}

	if limit <= 0 {
		return [][]byte{}, nil
	}

	capHint := computeScanCapHint(s.tree.Size(), limit)
	it := s.entryTreeIterator()
	if !seekForwardIteratorStart(&it, start) {
		return make([][]byte, 0, capHint), nil
	}
	return s.collectScanKeys(ctx, &it, end, limit, capHint, ts)
}

// seekForwardIteratorStart positions the iterator at the first key >= start.
// Returns true if such a position was found, false if no elements satisfy the bound.
func seekForwardIteratorStart(it *treemap.Iterator, start []byte) bool {
	if start == nil {
		return it.First()
	}
	it.Begin()
	return it.NextTo(func(key any, value any) bool {
		k, keyOK := key.([]byte)
		return keyOK && bytes.Compare(k, start) >= 0
	})
}

func (s *mvccStore) ReverseScanAt(ctx context.Context, start []byte, end []byte, limit int, ts uint64) ([]*KVPair, error) {
	return s.reverseScanAt(ctx, start, end, limit, ts, false)
}

func (s *mvccStore) ReverseScanKeyRowsAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*KVPair, error) {
	return s.reverseScanAt(ctx, start, end, limit, ts, true)
}

func (s *mvccStore) reverseScanAt(ctx context.Context, start, end []byte, limit int, ts uint64, keysOnly bool) ([]*KVPair, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.reverseScanAt(ctx, start, end, limit, ts, keysOnly)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if readTSCompacted(ts, s.minRetainedTS) {
		return nil, ErrReadTSCompacted
	}

	if limit <= 0 {
		return []*KVPair{}, nil
	}

	capHint := computeScanCapHint(s.tree.Size(), limit)
	result := make([]*KVPair, 0, capHint)
	it := s.entryTreeIterator()
	if !seekReverseIteratorStart(&it, end) {
		return result, nil
	}
	if _, err := s.collectReverseVisibleKVsWithPhysicalLimit(ctx, &it, start, limit, 0, ts, &result, keysOnly); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *mvccStore) ReverseScanAtPhysicalLimit(ctx context.Context, start []byte, end []byte, visibleLimit, physicalLimit int, ts uint64) ([]*KVPair, bool, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.ReverseScanAtPhysicalLimit(ctx, start, end, visibleLimit, physicalLimit, ts)
	}
	if err := ctx.Err(); err != nil {
		return nil, false, errors.WithStack(err)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, false, errors.WithStack(err)
	}
	if readTSCompacted(ts, s.minRetainedTS) {
		return nil, false, ErrReadTSCompacted
	}
	if visibleLimit <= 0 || physicalLimit <= 0 {
		return []*KVPair{}, false, nil
	}

	capHint := boundedScanResultCapacity(visibleLimit)
	if size := s.tree.Size(); size < capHint {
		capHint = size
	}
	if capHint < 0 {
		capHint = 0
	}
	result := make([]*KVPair, 0, capHint)
	it := s.entryTreeIterator()
	if !seekReverseIteratorStart(&it, end) {
		return result, false, nil
	}
	limitReached, err := s.collectReverseVisibleKVsWithPhysicalLimit(ctx, &it, start, visibleLimit, physicalLimit, ts, &result, false)
	return result, limitReached, err
}

func seekReverseIteratorStart(it *treemap.Iterator, end []byte) bool {
	if end == nil {
		return it.Last()
	}
	it.End()
	return it.PrevTo(func(key any, value any) bool {
		k, keyOK := key.([]byte)
		return keyOK && bytes.Compare(k, end) < 0
	})
}

func (s *mvccStore) collectReverseVisibleKVsWithPhysicalLimit(
	ctx context.Context,
	it *treemap.Iterator,
	start []byte,
	limit int,
	physicalLimit int,
	ts uint64,
	result *[]*KVPair,
	keysOnly bool,
) (bool, error) {
	visited := 0
	for ok := true; ok && len(*result) < limit; ok = it.Prev() {
		if err := ctx.Err(); err != nil {
			return false, errors.WithStack(err)
		}
		k, keyOK := it.Key().([]byte)
		if !keyOK {
			continue
		}
		if start != nil && bytes.Compare(k, start) < 0 {
			return false, nil
		}
		if physicalLimit > 0 && visited >= physicalLimit {
			return true, nil
		}
		visited++
		if err := s.appendVisibleReverseKV(it, k, ts, result, keysOnly); err != nil {
			return false, err
		}
	}
	return false, nil
}

func (s *mvccStore) appendVisibleReverseKV(it *treemap.Iterator, key []byte, ts uint64, result *[]*KVPair, keysOnly bool) error {
	versions, _ := it.Value().([]VersionedValue)
	val, visible, err := s.visibleRetainedValue(key, versions, ts)
	if err != nil {
		return err
	}
	if !visible {
		return nil
	}
	row := &KVPair{Key: bytes.Clone(key)}
	if !keysOnly {
		row.Value = bytes.Clone(val)
	}
	*result = append(*result, row)
	return nil
}

func (s *mvccStore) LatestCommitTS(ctx context.Context, key []byte) (uint64, bool, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.LatestCommitTS(ctx, key)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()

	ver, ok := s.latestVersionLocked(key)
	if !ok {
		return 0, false, nil
	}
	retired, err := s.versionRetirement.retired(key, ver.Value, ver.TS, ver.adoptionEpoch)
	if err != nil || retired {
		return 0, false, err
	}
	return ver.TS, true, nil
}

// CommittedVersionAt reports whether a version stamped EXACTLY commitTS
// exists for key. Versions are kept sorted by TS ascending, so a binary
// search for the exact timestamp answers the one-phase idempotency probe.
// A tombstone counts as present (the previous attempt committed a delete),
// matching the pebbleStore semantics.
//
// No retention guard is enforced here (codex P1 round-11): see pebbleStore
// CommittedVersionAt for the determinism rationale. The retention guard was
// added in round-10 to mirror GetAt semantics, but for the exact-TS probe
// used by FSM apply dedup it produced split-brain when replicas had
// diverging local minRetainedTS — some surface ErrReadTSCompacted, others
// see the version. Returning the raw existence answer is deterministic for
// single-version-per-key write sets (the option-2 use case).
func (s *mvccStore) CommittedVersionAt(ctx context.Context, key []byte, commitTS uint64) (bool, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.CommittedVersionAt(ctx, key, commitTS)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	v, ok := s.entryTreeGet(key)
	if !ok {
		return false, nil
	}
	vs, _ := v.([]VersionedValue)
	i := sort.Search(len(vs), func(i int) bool { return vs[i].TS >= commitTS })
	if i == len(vs) || vs[i].TS != commitTS {
		return false, nil
	}
	retired, err := s.versionRetirement.retired(key, vs[i].Value, commitTS, vs[i].adoptionEpoch)
	return !retired, err
}

func (s *mvccStore) CommittedValueAt(ctx context.Context, key []byte, commitTS uint64) ([]byte, bool, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.CommittedValueAt(ctx, key, commitTS)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	v, ok := s.entryTreeGet(key)
	if !ok {
		return nil, false, nil
	}
	vs, _ := v.([]VersionedValue)
	i := sort.Search(len(vs), func(i int) bool { return vs[i].TS >= commitTS })
	if i == len(vs) || vs[i].TS != commitTS || vs[i].Tombstone {
		return nil, false, nil
	}
	return bytes.Clone(vs[i].Value), true, nil
}

// ApplyMutationsRaft is provided to satisfy the MVCCStore interface. The
// in-memory store has no WAL and therefore no sync-mode distinction; this
// method delegates to ApplyMutations.
func (s *mvccStore) ApplyMutationsRaft(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	return s.ApplyMutations(ctx, mutations, readKeys, startTS, commitTS)
}

// ApplyMutationsRaftAt satisfies the MVCCStore interface. The in-memory
// store has no Pebble batch to bundle metaAppliedIndex in, so the
// appliedIndex argument is discarded — LastAppliedIndex on this
// backend would always read as missing and the skip optimisation
// would fall back to full restore. Acceptable: the in-memory store
// is only used in unit tests and the catalog bootstrap path.
func (s *mvccStore) ApplyMutationsRaftAt(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS, index uint64) error {
	if err := s.memoryEntryIndex(ctx, index); err != nil {
		return err
	}
	if sc := s.memoryEntryScope(ctx); sc != nil {
		return sc.result(sc.staged.applyMutations(ctx, mutations, readKeys, startTS, commitTS, false))
	}
	return s.ApplyMutations(ctx, mutations, readKeys, startTS, commitTS)
}

func (s *mvccStore) ApplyMutationsRaftAtFenced(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS, index uint64) error {
	if err := s.memoryEntryIndex(ctx, index); err != nil {
		return err
	}
	if sc := s.memoryEntryScope(ctx); sc != nil {
		return sc.result(sc.staged.applyMutations(ctx, mutations, readKeys, startTS, commitTS, true))
	}
	return s.applyMutations(ctx, mutations, readKeys, startTS, commitTS, true)
}

func (s *mvccStore) ApplyMutations(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	return s.applyMutations(ctx, mutations, readKeys, startTS, commitTS, false)
}

func (s *mvccStore) applyMutations(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64, fenced bool) error {
	if err := validateMemoryMutations(ctx, mutations, commitTS); err != nil {
		return err
	}
	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()
	if err := s.validateRetirementAndCommitFence(mutations, commitTS, fenced); err != nil {
		return err
	}

	if s.lastCommitTS > startTS || hasAbsenceGuards(mutations) || hasNonAdvertisedMVCCDependencies(mutations, readKeys) {
		if err := s.checkConflictsLocked(mutations, readKeys, startTS); err != nil {
			return err
		}
	}

	commitTS = s.alignCommitTS(commitTS)

	for _, mut := range mutations {
		switch mut.Op {
		case OpTypePut:
			s.putVersionLocked(mut.Key, mut.Value, commitTS, mut.ExpireAt)
		case OpTypeDelete:
			s.deleteVersionLocked(mut.Key, commitTS)
		}
		s.logMutation(ctx, "apply mutation", mut, commitTS)
	}

	return nil
}

// ApplyMutationsPreservingLastCommitTS validates and writes versions without
// advancing the store-wide LastCommitTS watermark. This is for local auxiliary
// data whose timestamps mirror a remote Raft leader's commit order but must not
// advertise that this replica has applied ordinary Raft entries up to that
// timestamp.
func (s *mvccStore) ApplyMutationsPreservingLastCommitTS(ctx context.Context, mutations []*KVPairMutation, readKeys [][]byte, startTS, commitTS uint64) error {
	if err := validateMemoryMutations(ctx, mutations, commitTS); err != nil {
		return err
	}
	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()
	if err := s.versionRetirement.validateMutations(mutations, commitTS); err != nil {
		return err
	}

	if err := s.checkConflictsLocked(mutations, readKeys, startTS); err != nil {
		return err
	}

	for _, mut := range mutations {
		switch mut.Op {
		case OpTypePut:
			if err := validateValueSize(mut.Value); err != nil {
				return err
			}
			s.putVersionLocked(mut.Key, mut.Value, commitTS, mut.ExpireAt)
		case OpTypeDelete:
			s.deleteVersionLocked(mut.Key, commitTS)
		default:
			return errors.WithStack(ErrUnknownOp)
		}
		s.logMutation(ctx, "apply mutation preserving last commit timestamp", mut, commitTS)
	}

	return nil
}

func (s *mvccStore) logMutation(ctx context.Context, message string, mut *KVPairMutation, commitTS uint64) {
	if s.log.Enabled(ctx, slog.LevelInfo) {
		s.log.LogAttrs(ctx, slog.LevelInfo, message,
			slog.String("key", string(mut.Key)),
			slog.Uint64("commit_ts", commitTS),
			slog.Bool("delete", mut.Op == OpTypeDelete))
	}
}

func (s *mvccStore) checkConflictsLocked(mutations []*KVPairMutation, readKeys [][]byte, startTS uint64) error {
	for _, mut := range mutations {
		if latestVer, ok := s.latestVersionLocked(mut.Key); ok && (mut.RequireAbsent || latestVer.TS > startTS) {
			s.writeConflicts.record(WriteConflictKindWrite, classifyWriteConflictKey(mut.Key))
			return NewWriteConflictError(mut.Key)
		}
	}
	for _, key := range readKeys {
		if latestVer, ok := s.latestVersionLocked(key); ok && latestVer.TS > startTS {
			s.writeConflicts.record(WriteConflictKindRead, classifyWriteConflictKey(key))
			return NewWriteConflictError(key)
		}
	}
	return nil
}

// WriteConflictCountsByPrefix returns a snapshot of OCC conflicts
// observed by this in-memory store. See pebbleStore for semantics.
func (s *mvccStore) WriteConflictCountsByPrefix() map[string]uint64 {
	return s.writeConflicts.snapshot()
}

// WriteConflictCount returns the aggregate OCC conflict count across
// all (kind, key_prefix) buckets.
func (s *mvccStore) WriteConflictCount() uint64 {
	return s.writeConflicts.total()
}

// DeletePrefixAt deletes all visible keys matching prefix by writing tombstones
// at commitTS. An empty prefix deletes all keys. Keys matching excludePrefix
// are preserved.
// DeletePrefixAtRaft delegates to DeletePrefixAt; the in-memory store has
// no WAL and therefore no sync-mode distinction.
func (s *mvccStore) DeletePrefixAtRaft(ctx context.Context, prefix []byte, excludePrefix []byte, commitTS uint64) error {
	return s.DeletePrefixAt(ctx, prefix, excludePrefix, commitTS)
}

// DeletePrefixAtRaftAt satisfies the MVCCStore interface — see
// ApplyMutationsRaftAt for the appliedIndex disposition rationale.
func (s *mvccStore) DeletePrefixAtRaftAt(ctx context.Context, prefix []byte, excludePrefix []byte, commitTS, index uint64) error {
	return s.DeletePrefixesAtRaftAt(ctx, []PrefixDelete{{Prefix: prefix, ExcludePrefix: excludePrefix}}, commitTS, index)
}

func (s *mvccStore) DeletePrefixesAtRaftAt(ctx context.Context, deletes []PrefixDelete, commitTS, index uint64) error {
	if err := s.memoryEntryIndex(ctx, index); err != nil {
		return err
	}
	if sc := s.memoryEntryScope(ctx); sc != nil {
		return sc.result(sc.staged.DeletePrefixesAtRaftAt(ctx, deletes, commitTS, index))
	}
	return s.deletePrefixesAt(deletes, commitTS)
}

func (s *mvccStore) DeletePrefixAt(ctx context.Context, prefix []byte, excludePrefix []byte, commitTS uint64) error {
	return s.deletePrefixesAt([]PrefixDelete{{Prefix: prefix, ExcludePrefix: excludePrefix}}, commitTS)
}

func (s *mvccStore) deletePrefixesAt(deletes []PrefixDelete, commitTS uint64) error {
	if len(deletes) == 0 {
		return nil
	}

	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()

	// Collect matching keys first since we cannot modify the tree while iterating.
	var toDelete [][]byte
	seen := make(map[string]struct{})
	for _, del := range deletes {
		var err error
		toDelete, err = s.collectDeletePrefixKeysLocked(del, commitTS, seen, toDelete)
		if err != nil {
			return err
		}
	}

	commitTS = s.alignCommitTS(commitTS)
	for _, k := range toDelete {
		s.deleteVersionLocked(k, commitTS)
	}

	return nil
}

// ---- Store / ScanStore methods ----

func (s *mvccStore) PutWithTTLAt(ctx context.Context, key []byte, value []byte, commitTS uint64, expireAt uint64) error {
	return s.PutAt(ctx, key, value, commitTS, expireAt)
}

func (s *mvccStore) ExpireAt(ctx context.Context, key []byte, expireAt uint64, commitTS uint64) error {
	if err := validateControlVersionKey(key, commitTS); err != nil {
		return err
	}
	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()

	ver, ok := s.latestVersionLocked(key)
	if !ok {
		return ErrKeyNotFound
	}
	retired, err := s.versionRetirement.retired(key, ver.Value, ver.TS, ver.adoptionEpoch)
	if err != nil {
		return err
	}
	if retired {
		return ErrKeyNotFound
	}
	if ver.Tombstone || (ver.ExpireAt != 0 && ver.ExpireAt <= commitTS) {
		return ErrKeyNotFound
	}
	if err := s.versionRetirement.validateWrite(key, ver.Value, commitTS); err != nil {
		return err
	}

	s.putVersionLocked(key, ver.Value, s.alignCommitTS(commitTS), expireAt)
	if s.log.Enabled(ctx, slog.LevelInfo) {
		s.log.InfoContext(ctx, "expire",
			slog.String("key", string(key)),
			slog.Uint64("expire_at", expireAt),
		)
	}
	return nil
}

func (s *mvccStore) Scan(_ context.Context, start []byte, end []byte, limit int) ([]*KVPair, error) {
	return s.ScanAt(context.Background(), start, end, limit, s.readTS())
}

func (s *mvccStore) Snapshot() (Snapshot, error) {
	f, err := os.CreateTemp("", "elastickv-mvcc-snapshot-*")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	path := f.Name()
	if err := s.writeSnapshotFile(f); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return nil, err
	}
	return newFileSnapshot(f, path), nil
}

func (s *mvccStore) Restore(r io.Reader) error {
	return s.restoreSnapshot(r, nil)
}

func (s *mvccStore) RestoreWithRaftSnapshotCommit(r io.Reader, commit func() error) error {
	return s.restoreSnapshot(r, func(*treemap.Map, *mvccSnapshotMigrationMetadata) error {
		return commit()
	})
}

func (s *mvccStore) restoreSnapshot(r io.Reader, validate func(*treemap.Map, *mvccSnapshotMigrationMetadata) error) error {
	br := bufio.NewReader(r)
	streaming, err := isStreamingMVCCSnapshot(br)
	if err != nil {
		return errors.WithStack(err)
	}
	if !streaming {
		return errors.New("unrecognized snapshot format: unknown magic header")
	}
	return s.restoreStreamingSnapshot(br, validate)
}

func isStreamingMVCCSnapshot(r *bufio.Reader) (bool, error) {
	header, err := r.Peek(len(mvccSnapshotMagic))
	if err != nil {
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		return false, errors.WithStack(err)
	}
	return bytes.Equal(header, mvccSnapshotMagic[:]), nil
}

func (s *mvccStore) writeSnapshotFile(f *os.File) error {
	// The version and the body are chosen under one lock: the version depends on
	// which metadata maps are populated, so releasing between the header and the
	// body would let a concurrent migration write a body the header does not
	// describe.
	s.mtx.RLock()
	defer s.mtx.RUnlock()

	version, err := s.snapshotVersionLocked()
	if err != nil {
		return err
	}
	checksumOffset, err := writeMVCCSnapshotHeader(f, version)
	if err != nil {
		return err
	}
	sum, err := s.writeSnapshotBodyLocked(f, version)
	if err != nil {
		return err
	}
	return finalizeMVCCSnapshotFile(f, checksumOffset, sum)
}

func (s *mvccStore) snapshotVersionLocked() (uint32, error) {
	version := mvccSnapshotVersionForState(
		s.migrationAcks, s.migrationHLCFloors, s.migrationPromotions, s.migrationReadinessCache, s.migrationRetired)
	if len(s.migrationOwnership) > 0 {
		version = mvccSnapshotVersionV6
	}
	if partitionHasEvidence(s.migrationPartitions) {
		version = mvccSnapshotVersionV7
	}
	if len(s.raftControl) != 0 || s.controlAppliedIndex != 0 {
		version = mvccSnapshotVersionV8
	}
	if s.versionRetirement.adoptionEpoch != 0 {
		version = mvccSnapshotVersionV9
	}
	if hasV4Data(s.raftControl) {
		version = mvccSnapshotVersionV10
	}
	if route, err := snapshotRouteRecord(s.raftControl); err != nil {
		return 0, err
	} else if route.DedicatedControl {
		version = mvccSnapshotVersionV11
	}
	return version, nil
}

// mvccSnapshotVersionForState returns the oldest snapshot layout that can carry
// this state. Every version is its predecessor plus one trailing metadata
// field, so a store holding none of that metadata still emits the layout older
// binaries already parse. Emitting the newest layout unconditionally would
// strand a not-yet-upgraded follower mid-rolling-upgrade on a snapshot it
// rejects as unsupported, even on a cluster where the migration opcodes have
// never been enabled and there is nothing extra to carry.
func mvccSnapshotVersionForState(
	acks map[migrationAckID]migrationImportAck,
	floors map[uint64]uint64,
	promotions map[uint64]PromotionState,
	readiness []TargetStagedReadinessState,
	retired ...map[uint64]struct{},
) uint32 {
	switch {
	case len(retired) > 0 && len(retired[0]) > 0:
		return mvccSnapshotVersionV5
	case len(readiness) > 0:
		return mvccSnapshotVersionV4
	case len(promotions) > 0:
		return mvccSnapshotVersionV3
	case len(acks) > 0 || len(floors) > 0:
		return mvccSnapshotVersionV2
	default:
		return mvccSnapshotVersionV1
	}
}

func writeMVCCSnapshotHeader(f *os.File, version uint32) (int64, error) {
	if _, err := f.Write(mvccSnapshotMagic[:]); err != nil {
		return 0, errors.WithStack(err)
	}
	if err := binary.Write(f, binary.LittleEndian, version); err != nil {
		return 0, errors.WithStack(err)
	}
	checksumOffset, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if err := binary.Write(f, binary.LittleEndian, uint32(0)); err != nil {
		return 0, errors.WithStack(err)
	}
	return checksumOffset, nil
}

func (s *mvccStore) writeSnapshotBodyLocked(f *os.File, version uint32) (uint32, error) {
	hash := crc32.NewIEEE()
	bw := bufio.NewWriter(f)
	w := io.MultiWriter(bw, hash)

	if err := writeMVCCSnapshotMetadata(
		w,
		version,
		s.lastCommitTS,
		s.minRetainedTS,
		s.migrationAcks,
		s.migrationHLCFloors,
		s.migrationPromotions,
		s.migrationReadinessCache,
		s.migrationRetired,
		s.migrationOwnership,
	); err != nil {
		return 0, err
	}
	if err := s.writeSnapshotControlTail(w, version); err != nil {
		return 0, err
	}
	iter := s.entryTreeIterator()
	for iter.Next() {
		key, ok := iter.Key().([]byte)
		if !ok {
			continue
		}
		versions, ok := iter.Value().([]VersionedValue)
		if !ok {
			continue
		}
		if err := writeMVCCSnapshotEntry(w, key, versions, version); err != nil {
			return 0, err
		}
	}
	if err := bw.Flush(); err != nil {
		return 0, errors.WithStack(err)
	}
	return hash.Sum32(), nil
}

func writeMVCCSnapshotMetadata(
	w io.Writer,
	version uint32,
	lastCommitTS uint64,
	minRetainedTS uint64,
	migrationAcks map[migrationAckID]migrationImportAck,
	migrationHLCFloors map[uint64]uint64,
	migrationPromotions map[uint64]PromotionState,
	migrationReadiness []TargetStagedReadinessState,
	migrationRetired map[uint64]struct{},
	migrationOwnership ...[]MigrationOwnershipState,
) error {
	if err := binary.Write(w, binary.LittleEndian, lastCommitTS); err != nil {
		return errors.WithStack(err)
	}
	if err := binary.Write(w, binary.LittleEndian, minRetainedTS); err != nil {
		return errors.WithStack(err)
	}
	if version == mvccSnapshotVersionV1 {
		return nil
	}
	if err := writeMVCCSnapshotBytes(w, encodeMigrationImportAcks(migrationAcks)); err != nil {
		return err
	}
	if err := writeMVCCSnapshotBytes(w, encodeMigrationHLCFloors(migrationHLCFloors)); err != nil {
		return err
	}
	if version < mvccSnapshotVersionV3 {
		return nil
	}
	if err := writeMVCCSnapshotBytes(w, encodeMigrationPromotionStates(migrationPromotions)); err != nil {
		return err
	}
	if version < mvccSnapshotVersionV4 {
		return nil
	}
	if err := writeMVCCSnapshotReadinessStates(w, migrationReadiness); err != nil {
		return err
	}
	return writeMVCCSnapshotServingMetadata(w, version, migrationRetired, migrationOwnership...)
}

func writeMVCCSnapshotServingMetadata(w io.Writer, version uint32, migrationRetired map[uint64]struct{}, migrationOwnership ...[]MigrationOwnershipState) error {
	if version < mvccSnapshotVersionV5 {
		return nil
	}
	if err := writeMVCCSnapshotBytes(w, encodeMigrationRetiredJobs(migrationRetired)); err != nil {
		return err
	}
	if version < mvccSnapshotVersionV6 {
		return nil
	}
	var ownership []MigrationOwnershipState
	if len(migrationOwnership) > 0 {
		ownership = migrationOwnership[0]
	}
	data, err := encodeMigrationOwnership(ownership)
	if err != nil {
		return err
	}
	return writeMVCCSnapshotBytes(w, data)
}

// writeMVCCSnapshotReadinessStates emits the V4 trailer: a count followed by
// one length-prefixed encoded state each. The states are stored as a sequence
// rather than one opaque blob so a corrupt entry is localised to its own
// record instead of failing the whole map decode.
func writeMVCCSnapshotReadinessStates(w io.Writer, states []TargetStagedReadinessState) error {
	if err := binary.Write(w, binary.LittleEndian, uint64(len(states))); err != nil {
		return errors.WithStack(err)
	}
	for _, state := range states {
		if err := writeMVCCSnapshotBytes(w, encodeTargetStagedReadinessState(state)); err != nil {
			return err
		}
	}
	return nil
}

func finalizeMVCCSnapshotFile(f *os.File, checksumOffset int64, sum uint32) error {
	if _, err := f.Seek(checksumOffset, io.SeekStart); err != nil {
		return errors.WithStack(err)
	}
	if err := binary.Write(f, binary.LittleEndian, sum); err != nil {
		return errors.WithStack(err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func writeMVCCSnapshotBytes(w io.Writer, data []byte) error {
	if err := binary.Write(w, binary.LittleEndian, uint64(len(data))); err != nil {
		return errors.WithStack(err)
	}
	if _, err := w.Write(data); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func writeMVCCSnapshotEntry(w io.Writer, key []byte, versions []VersionedValue, formatVersion uint32) error {
	if err := binary.Write(w, binary.LittleEndian, uint64(len(key))); err != nil {
		return errors.WithStack(err)
	}
	if _, err := w.Write(key); err != nil {
		return errors.WithStack(err)
	}
	if err := binary.Write(w, binary.LittleEndian, uint64(len(versions))); err != nil {
		return errors.WithStack(err)
	}
	for _, version := range versions {
		if err := writeMVCCSnapshotVersion(w, version, formatVersion); err != nil {
			return err
		}
	}
	return nil
}

func writeMVCCSnapshotVersion(w io.Writer, version VersionedValue, formatVersion uint32) error {
	if formatVersion < mvccSnapshotVersionV9 && version.adoptionEpoch != 0 {
		return errors.WithStack(ErrVersionRetirementUnavailable)
	}
	if err := binary.Write(w, binary.LittleEndian, version.TS); err != nil {
		return errors.WithStack(err)
	}
	if _, err := w.Write([]byte{mvccSnapshotTombstoneByte(version.Tombstone)}); err != nil {
		return errors.WithStack(err)
	}
	if err := binary.Write(w, binary.LittleEndian, version.ExpireAt); err != nil {
		return errors.WithStack(err)
	}
	if formatVersion >= mvccSnapshotVersionV9 {
		if err := binary.Write(w, binary.LittleEndian, version.adoptionEpoch); err != nil {
			return errors.WithStack(err)
		}
	}
	if err := binary.Write(w, binary.LittleEndian, uint64(len(version.Value))); err != nil {
		return errors.WithStack(err)
	}
	if _, err := w.Write(version.Value); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func (s *mvccStore) collectDeletePrefixKeysLocked(del PrefixDelete, commitTS uint64, seen map[string]struct{}, toDelete [][]byte) ([][]byte, error) {
	it := s.entryTreeIterator()
	var started bool
	if len(del.Prefix) > 0 {
		started = seekForwardIteratorStart(&it, del.Prefix)
	} else {
		started = it.First()
	}
	for ok := started; ok; ok = it.Next() {
		k, keyOK := it.Key().([]byte)
		if !keyOK {
			continue
		}
		if !bytes.HasPrefix(k, del.Prefix) {
			break
		}
		if len(del.ExcludePrefix) > 0 && bytes.HasPrefix(k, del.ExcludePrefix) {
			continue
		}
		versions, _ := it.Value().([]VersionedValue)
		visible, err := s.prefixDeletableVersion(k, versions, commitTS)
		if err != nil {
			return nil, err
		}
		if !visible {
			continue
		}
		dedupeKey := string(k)
		if _, ok := seen[dedupeKey]; ok {
			continue
		}
		seen[dedupeKey] = struct{}{}
		toDelete = append(toDelete, bytes.Clone(k))
	}
	return toDelete, nil
}

func (s *mvccStore) prefixDeletableVersion(key []byte, versions []VersionedValue, ts uint64) (bool, error) {
	_, visible, err := s.visibleRetainedValue(key, versions, ts)
	if err != nil || !visible {
		return false, err
	}
	return true, s.versionRetirement.validateWrite(key, nil, ts)
}

func mvccSnapshotTombstoneByte(tombstone bool) byte {
	if tombstone {
		return 1
	}
	return 0
}

func (s *mvccStore) restoreStreamingSnapshot(r io.Reader, validate func(*treemap.Map, *mvccSnapshotMigrationMetadata) error) error {
	version, expected, err := readMVCCSnapshotHeader(r)
	if err != nil {
		return err
	}

	tree, lastCommitTS, minRetainedTS, meta, actual, err := restoreStreamingMVCCSnapshotBody(r, version)
	if err != nil {
		return err
	}
	if actual != expected {
		return errors.WithStack(ErrInvalidChecksum)
	}
	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()
	candidate := &mvccStore{tree: tree, minRetainedTS: minRetainedTS, raftControl: meta.raftControl, controlAppliedIndex: meta.controlAppliedIndex}
	if err := s.verifyParticipantSnapshot(candidate); err != nil {
		return err
	}
	if validate != nil {
		if err := validate(tree, &meta); err != nil {
			return err
		}
	}
	retirement, err := recoverVersionRetirements(s, meta.raftControl[versionRetirementMetadataKey], s.versionRetirement.compiler)
	if err != nil {
		return err
	}
	epoch, err := decodeVersionAdoptionEpoch(meta.raftControl[versionAdoptionMetadataKey])
	if err != nil {
		return err
	}
	retirement, err = validateVersionRetirementEpochs(retirement, epoch)
	if err != nil {
		return err
	}

	s.tree = tree
	s.lastCommitTS = lastCommitTS
	s.minRetainedTS = minRetainedTS
	s.migrationAcks = meta.acks
	s.migrationHLCFloors = meta.floors
	s.migrationPromotions = meta.promotions
	s.migrationReadiness = targetReadinessStateMap(meta.readiness)
	s.migrationRetired = meta.retired
	s.migrationOwnership = meta.ownership
	s.migrationPartitions = meta.partitions
	s.migrationAdmission = buildMigrationServingAdmission(meta.ownership, meta.partitions)
	s.migrationReadinessCache = cloneTargetStagedReadinessStates(meta.readiness)
	s.raftControl, s.controlAppliedIndex = meta.raftControl, meta.controlAppliedIndex
	s.versionRetirement = retirement
	return nil
}

func readMVCCSnapshotHeader(r io.Reader) (uint32, uint32, error) {
	var magic [8]byte
	if _, err := io.ReadFull(r, magic[:]); err != nil {
		return 0, 0, errors.WithStack(err)
	}
	if magic != mvccSnapshotMagic {
		return 0, 0, errors.WithStack(ErrInvalidChecksum)
	}

	var version uint32
	if err := binary.Read(r, binary.LittleEndian, &version); err != nil {
		return 0, 0, errors.WithStack(err)
	}
	if version < mvccSnapshotVersionV1 || version > mvccSnapshotVersionV11 {
		return 0, 0, errors.WithStack(errors.Newf("unsupported mvcc snapshot version %d", version))
	}

	var expected uint32
	if err := binary.Read(r, binary.LittleEndian, &expected); err != nil {
		return 0, 0, errors.WithStack(err)
	}
	return version, expected, nil
}

func restoreStreamingMVCCSnapshotBody(
	r io.Reader,
	version uint32,
) (*treemap.Map, uint64, uint64, mvccSnapshotMigrationMetadata, uint32, error) {
	hash := crc32.NewIEEE()
	body := io.TeeReader(r, hash)

	lastCommitTS, minRetainedTS, meta, err := readMVCCSnapshotMetadata(body, version)
	if err != nil {
		return nil, 0, 0, mvccSnapshotMigrationMetadata{}, 0, err
	}

	epoch, err := snapshotVersionAdoptionEpoch(version, meta.raftControl)
	if err != nil {
		return nil, 0, 0, mvccSnapshotMigrationMetadata{}, 0, err
	}
	if err := readV4DataSnapshot(body, version, meta.raftControl, func(key, value []byte) error {
		meta.raftControl[string(key)] = value
		return nil
	}); err != nil {
		return nil, 0, 0, mvccSnapshotMigrationMetadata{}, 0, err
	}
	tree, err := readMVCCSnapshotTree(body, version, epoch)
	if err != nil {
		return nil, 0, 0, mvccSnapshotMigrationMetadata{}, 0, err
	}

	return tree, lastCommitTS, minRetainedTS, meta, hash.Sum32(), nil
}

func readMVCCSnapshotMetadata(
	r io.Reader,
	version uint32,
) (uint64, uint64, mvccSnapshotMigrationMetadata, error) {
	var lastCommitTS uint64
	if err := binary.Read(r, binary.LittleEndian, &lastCommitTS); err != nil {
		return 0, 0, mvccSnapshotMigrationMetadata{}, errors.WithStack(err)
	}
	var minRetainedTS uint64
	if err := binary.Read(r, binary.LittleEndian, &minRetainedTS); err != nil {
		return 0, 0, mvccSnapshotMigrationMetadata{}, errors.WithStack(err)
	}
	if version == mvccSnapshotVersionV1 {
		return lastCommitTS, minRetainedTS, emptyMVCCSnapshotMigrationMetadata(), nil
	}

	migrationAcks, migrationHLCFloors, err := readMVCCSnapshotImportMetadata(r)
	if err != nil {
		return 0, 0, mvccSnapshotMigrationMetadata{}, err
	}

	migrationPromotions, err := readMVCCSnapshotPromotionMetadata(r, version)
	if err != nil {
		return 0, 0, mvccSnapshotMigrationMetadata{}, err
	}

	migrationReadiness, err := readMVCCSnapshotReadinessStates(r, version)
	if err != nil {
		return 0, 0, mvccSnapshotMigrationMetadata{}, err
	}
	retired, ownership, err := readMVCCSnapshotServingMetadata(r, version)
	if err != nil {
		return 0, 0, mvccSnapshotMigrationMetadata{}, err
	}
	partitions, err := readSnapshotPartitions(r, version)
	if err != nil {
		return 0, 0, mvccSnapshotMigrationMetadata{}, err
	}
	control, controlIndex, err := readRaftControlSnapshot(r, version)
	if err != nil {
		return 0, 0, mvccSnapshotMigrationMetadata{}, err
	}
	return lastCommitTS, minRetainedTS, mvccSnapshotMigrationMetadata{
		raftControl:         control,
		controlAppliedIndex: controlIndex,
		acks:                migrationAcks,
		floors:              migrationHLCFloors,
		promotions:          migrationPromotions,
		readiness:           migrationReadiness,
		retired:             retired,
		ownership:           ownership,
		partitions:          partitions,
	}, nil
}

func readMVCCSnapshotImportMetadata(r io.Reader) (map[migrationAckID]migrationImportAck, map[uint64]uint64, error) {
	ackData, err := readMVCCSnapshotBytes(r, "snapshot migration acks")
	if err != nil {
		return nil, nil, err
	}
	acks, ok := decodeMigrationImportAcks(ackData)
	if !ok {
		return nil, nil, errors.New("invalid snapshot migration acks")
	}
	floorData, err := readMVCCSnapshotBytes(r, "snapshot migration hlc floors")
	if err != nil {
		return nil, nil, err
	}
	floors, ok := decodeMigrationHLCFloors(floorData)
	if !ok {
		return nil, nil, errors.New("invalid snapshot migration hlc floors")
	}
	return acks, floors, nil
}

func readMVCCSnapshotServingMetadata(r io.Reader, version uint32) (map[uint64]struct{}, []MigrationOwnershipState, error) {
	retired := make(map[uint64]struct{})
	if version >= mvccSnapshotVersionV5 {
		data, readErr := readMVCCSnapshotBytes(r, "snapshot migration retirement")
		if readErr != nil {
			return nil, nil, readErr
		}
		var valid bool
		retired, valid = decodeMigrationRetiredJobs(data)
		if !valid {
			return nil, nil, errors.New("invalid snapshot migration retirement")
		}
	}

	var ownership []MigrationOwnershipState
	if version >= mvccSnapshotVersionV6 {
		data, readErr := readMVCCSnapshotBytes(r, "snapshot migration ownership")
		if readErr != nil {
			return nil, nil, readErr
		}
		var err error
		ownership, err = decodeMigrationOwnership(data)
		if err != nil {
			return nil, nil, err
		}
	}
	return retired, ownership, nil
}

// mvccSnapshotMigrationMetadata is the version-layered trailer that follows
// (lastCommitTS, minRetainedTS). Each version adds exactly one field to its
// predecessor: V2 adds acks+floors, V3 adds promotions, V4 adds readiness,
// and V5 adds permanent per-job retirement witnesses.
// Bundling them keeps the reader/restore signatures from growing a return
// value per layer.
type mvccSnapshotMigrationMetadata struct {
	raftControl         map[string][]byte
	controlAppliedIndex uint64
	acks                map[migrationAckID]migrationImportAck
	floors              map[uint64]uint64
	promotions          map[uint64]PromotionState
	readiness           []TargetStagedReadinessState
	retired             map[uint64]struct{}
	ownership           []MigrationOwnershipState
	partitions          MigrationOwnershipPartitionState
}

func emptyMVCCSnapshotMigrationMetadata() mvccSnapshotMigrationMetadata {
	return mvccSnapshotMigrationMetadata{
		raftControl: make(map[string][]byte),
		acks:        make(map[migrationAckID]migrationImportAck),
		floors:      make(map[uint64]uint64),
		promotions:  make(map[uint64]PromotionState),
		retired:     make(map[uint64]struct{}),
	}
}

// readMVCCSnapshotReadinessStates mirrors writeMVCCSnapshotReadinessStates.
// Pre-V4 snapshots carry no trailer, so the target rebuilds its readiness view
// from the migration catalog instead of the snapshot.
func readMVCCSnapshotReadinessStates(r io.Reader, version uint32) ([]TargetStagedReadinessState, error) {
	if version < mvccSnapshotVersionV4 {
		return nil, nil
	}
	var count uint64
	if err := binary.Read(r, binary.LittleEndian, &count); err != nil {
		return nil, errors.WithStack(err)
	}
	if count > maxSnapshotVersionCount {
		return nil, errors.Wrapf(ErrSnapshotVersionCountTooLarge, "readiness states %d > %d", count, maxSnapshotVersionCount)
	}
	states := make([]TargetStagedReadinessState, 0, count)
	for range count {
		encoded, err := readMVCCSnapshotBytes(r, "snapshot migration readiness state")
		if err != nil {
			return nil, err
		}
		state, ok := decodeTargetStagedReadinessState(encoded)
		if !ok {
			return nil, errors.New("invalid snapshot migration readiness state")
		}
		states = append(states, state)
	}
	sortTargetStagedReadinessStates(states)
	return states, nil
}

func targetReadinessStateMap(states []TargetStagedReadinessState) map[uint64]TargetStagedReadinessState {
	out := make(map[uint64]TargetStagedReadinessState, len(states))
	for _, state := range states {
		cloned := cloneTargetStagedReadinessState(state)
		out[cloned.JobID] = cloned
	}
	return out
}

func readMVCCSnapshotPromotionMetadata(r io.Reader, version uint32) (map[uint64]PromotionState, error) {
	if version < mvccSnapshotVersionV3 {
		return make(map[uint64]PromotionState), nil
	}
	promotionData, err := readMVCCSnapshotBytes(r, "snapshot migration promotions")
	if err != nil {
		return nil, err
	}
	migrationPromotions, ok := decodeMigrationPromotionStates(promotionData)
	if !ok {
		return nil, errors.New("invalid snapshot migration promotions")
	}
	return migrationPromotions, nil
}

func readMVCCSnapshotBytes(r io.Reader, field string) ([]byte, error) {
	var dataLen uint64
	if err := binary.Read(r, binary.LittleEndian, &dataLen); err != nil {
		return nil, errors.WithStack(err)
	}
	decodedLen, err := restoreFieldLenInt(dataLen, field, maxSnapshotValueSize)
	if err != nil {
		return nil, err
	}
	data := make([]byte, decodedLen)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, errors.WithStack(err)
	}
	return data, nil
}

func readMVCCSnapshotTree(r io.Reader, formatVersion uint32, adoptionCeiling uint64) (*treemap.Map, error) {
	tree := treemap.NewWith(byteSliceComparator)
	for {
		key, versions, eof, err := readMVCCSnapshotEntry(r, formatVersion, adoptionCeiling)
		if err != nil {
			return nil, err
		}
		if eof {
			return tree, nil
		}
		// The in-memory store searches these slices directly after restore.
		if !slices.IsSortedFunc(versions, func(a, b VersionedValue) int { return cmp.Compare(a.TS, b.TS) }) {
			return nil, errors.New("mvcc snapshot contains out-of-order versions")
		}
		tree.Put(key, versions)
	}
}

func readMVCCSnapshotEntry(r io.Reader, formatVersion uint32, adoptionCeiling uint64) ([]byte, []VersionedValue, bool, error) {
	var keyLen uint64
	if err := binary.Read(r, binary.LittleEndian, &keyLen); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil, true, nil
		}
		return nil, nil, false, errors.WithStack(err)
	}
	if keyLen > maxSnapshotStoredKeySize {
		return nil, nil, false, errors.Wrapf(ErrSnapshotKeyTooLarge, "%d > %d", keyLen, maxSnapshotStoredKeySize)
	}

	key := make([]byte, keyLen)
	if _, err := io.ReadFull(r, key); err != nil {
		return nil, nil, false, errors.WithStack(err)
	}

	var versionCount uint64
	if err := binary.Read(r, binary.LittleEndian, &versionCount); err != nil {
		return nil, nil, false, errors.WithStack(err)
	}
	if versionCount > maxSnapshotVersionCount {
		return nil, nil, false, errors.Wrapf(ErrSnapshotVersionCountTooLarge, "%d > %d", versionCount, maxSnapshotVersionCount)
	}
	versions := make([]VersionedValue, 0, versionCount)
	for i := uint64(0); i < versionCount; i++ {
		version, err := readMVCCSnapshotVersion(r, formatVersion, adoptionCeiling)
		if err != nil {
			return nil, nil, false, err
		}
		if err := validateControlVersionKey(key, version.TS); err != nil {
			return nil, nil, false, err
		}
		versions = append(versions, version)
	}
	return key, versions, false, nil
}

func readMVCCSnapshotVersion(r io.Reader, formatVersion uint32, adoptionCeiling uint64) (VersionedValue, error) {
	var ts uint64
	if err := binary.Read(r, binary.LittleEndian, &ts); err != nil {
		return VersionedValue{}, errors.WithStack(err)
	}

	var tombstone [1]byte
	if _, err := io.ReadFull(r, tombstone[:]); err != nil {
		return VersionedValue{}, errors.WithStack(err)
	}

	var expireAt uint64
	if err := binary.Read(r, binary.LittleEndian, &expireAt); err != nil {
		return VersionedValue{}, errors.WithStack(err)
	}
	var adoptionEpoch uint64
	if formatVersion >= mvccSnapshotVersionV9 {
		if err := binary.Read(r, binary.LittleEndian, &adoptionEpoch); err != nil {
			return VersionedValue{}, errors.WithStack(err)
		}
		if adoptionEpoch > adoptionCeiling {
			return VersionedValue{}, errors.WithStack(ErrVersionRetirementConflict)
		}
	}

	var valueLen uint64
	if err := binary.Read(r, binary.LittleEndian, &valueLen); err != nil {
		return VersionedValue{}, errors.WithStack(err)
	}
	decodedValueLen, err := restoreFieldLenInt(valueLen, "snapshot value", maxSnapshotValueSize)
	if err != nil {
		return VersionedValue{}, err
	}
	value := make([]byte, decodedValueLen)
	if _, err := io.ReadFull(r, value); err != nil {
		return VersionedValue{}, errors.WithStack(err)
	}

	return VersionedValue{
		TS:            ts,
		Value:         value,
		Tombstone:     tombstone[0] != 0,
		ExpireAt:      expireAt,
		adoptionEpoch: adoptionEpoch,
	}, nil
}

// compactKeepIndex returns the index from which versions should be kept when
// compacting with the given minTS. Returns -1 when no compaction is needed.
func compactKeepIndex(versions []VersionedValue, minTS uint64) int {
	keepIdx := versionUpperBound(versions, minTS) - 1
	if keepIdx <= 0 {
		return -1
	}
	return keepIdx
}

func compactVersions(versions []VersionedValue, minTS uint64) ([]VersionedValue, bool) {
	keepIdx := compactKeepIndex(versions, minTS)
	if keepIdx < 0 {
		return versions, false
	}
	newVersions := make([]VersionedValue, len(versions)-keepIdx)
	copy(newVersions, versions[keepIdx:])
	return newVersions, true
}

const compactScanBatchSize = 500

func (s *mvccStore) compactPhase1(minTS uint64) []compactEntry {
	var pending []compactEntry
	s.mtx.RLock()
	it := s.entryTreeIterator()
	for it.Next() {
		versions, ok := it.Value().([]VersionedValue)
		if !ok {
			continue
		}
		keyBytes, ok := it.Key().([]byte)
		if !ok {
			continue
		}
		if compactKeepIndex(versions, minTS) >= 0 {
			pending = append(pending, compactEntry{
				key: bytes.Clone(keyBytes),
			})
		}
	}
	s.mtx.RUnlock()
	return pending
}

func (s *mvccStore) compactPhase2Locked(pending []compactEntry, minTS uint64) int {
	updatedTotal := 0
	for i := 0; i < len(pending); i += compactScanBatchSize {
		end := i + compactScanBatchSize
		if end > len(pending) {
			end = len(pending)
		}
		batch := pending[i:end]

		s.mtx.Lock()
		for _, e := range batch {
			cur, found := s.entryTreeGet(e.key)
			if !found {
				continue
			}
			versions, ok := cur.([]VersionedValue)
			if !ok {
				continue
			}
			fresh, changed := compactVersions(versions, minTS)
			if changed {
				s.entryTreePut(e.key, fresh)
				updatedTotal++
			}
		}
		s.mtx.Unlock()
	}
	return updatedTotal
}

func (s *mvccStore) Compact(ctx context.Context, minTS uint64) error {
	if err := s.rejectMemoryEntry(ctx); err != nil {
		return err
	}
	// Serialize the hold check, every pruning batch and the floor update
	// with Raft entries. A prepare must never observe a partial compaction.
	s.applyMu.Lock()
	if s.historyHeldLocked() {
		s.applyMu.Unlock()
		return errors.WithStack(ErrMVCCHistoryHeld)
	}
	pending := s.compactPhase1(minTS)
	updatedTotal := s.compactPhase2Locked(pending, minTS)

	s.mtx.Lock()
	if minTS > s.minRetainedTS {
		s.minRetainedTS = minTS
	}
	s.mtx.Unlock()
	s.applyMu.Unlock()

	s.log.InfoContext(ctx, "compact",
		slog.Uint64("min_ts", minTS),
		slog.Int("updated_keys", updatedTotal),
	)
	return nil
}

func (s *mvccStore) Close() error {
	return nil
}
