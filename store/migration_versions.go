package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"sort"

	"github.com/cockroachdb/errors"
	"github.com/emirpasic/gods/maps/treemap"
)

// MigrationPagePayloadBudget leaves framing headroom in the 64 MiB peer
// transport. Transfer checks include a full-key cursor; this is not a limit
// on ordinary writes, which retain their existing admission semantics.
const MigrationPagePayloadBudget = 63 << 20
const migrationStagedKeyPrefix = "!migstage|"

func MigrationVersionFitsTransfer(key, value []byte) bool {
	const cursorAndFramingBytes = 128
	return len(key) <= (MigrationPagePayloadBudget-cursorAndFramingBytes)/2 &&
		len(value) <= MigrationPagePayloadBudget-cursorAndFramingBytes-2*len(key)
}

const (
	exportCursorTagEmitted byte = iota
	exportCursorTagScanned
	exportCursorTagPrunedKey
	exportCursorTagSkippedKey

	exportCursorLogicalOrder = 0x80

	migrationAckMetaKey      = "_migack"
	migrationHLCFloorMetaKey = "_mighlc"
	migrationPromoteMetaKey  = "_migpromote"
	migrationMetadataVersion = 1

	migrationAckPrefix                 = "!migstage|ack|"
	migrationReadyPrefix               = "!migstage|ready|"
	migrationUint64Bytes               = 8
	migrationAckKeyIDBytes             = 2 * migrationUint64Bytes
	exportVersionSizeOverhead          = 24
	defaultSparseExportMaxScannedBytes = 1 << 20
)

var (
	migrationAckMetaKeyBytes      = []byte(migrationAckMetaKey)
	migrationHLCFloorMetaKeyBytes = []byte(migrationHLCFloorMetaKey)
	migrationPromoteMetaKeyBytes  = []byte(migrationPromoteMetaKey)
)

type exportCursorPosition struct {
	key      []byte
	commitTS uint64
	tag      byte
	hasKey   bool
	logical  bool
}

type migrationAckID struct {
	jobID     uint64
	bracketID uint64
}

type migrationImportAck struct {
	batchSeq uint64
	cursor   []byte
}

// A history mutation planned independently by each replica can select
// different versions after a format change or local GC.
var ErrLogicalHistoryCommandRequired = errors.New("MemComparable history changes require a replicated exact-version plan")

// ErrExportOrderChanged means a cursor was produced in a different physical
// scan order. Callers must rescan from the start of the bracket.
var ErrExportOrderChanged = errors.Wrap(ErrInvalidExportCursor, "export cursor uses a different scan order; restart the export")

func (f pebbleKeyFormat) encodeExportCursor(key []byte, commitTS uint64, tag byte) []byte {
	if f == pebbleMemComparableKeys {
		tag |= exportCursorLogicalOrder
	}
	return encodeExportCursor(key, commitTS, tag)
}

func encodeExportCursor(key []byte, commitTS uint64, tag byte) []byte {
	var buf []byte
	buf = binary.AppendUvarint(buf, lenAsUint64(len(key)))
	buf = append(buf, key...)
	buf = binary.AppendUvarint(buf, commitTS)
	buf = append(buf, tag)
	return buf
}

func decodeExportCursor(cursor []byte) (exportCursorPosition, error) {
	if len(cursor) == 0 {
		return exportCursorPosition{}, nil
	}
	keyLen, n := binary.Uvarint(cursor)
	if n <= 0 {
		return exportCursorPosition{}, errors.WithStack(ErrInvalidExportCursor)
	}
	rest := cursor[n:]
	if keyLen > lenAsUint64(len(rest)) {
		return exportCursorPosition{}, errors.WithStack(ErrInvalidExportCursor)
	}
	key := bytes.Clone(rest[:keyLen])
	rest = rest[keyLen:]
	commitTS, n := binary.Uvarint(rest)
	if n <= 0 {
		return exportCursorPosition{}, errors.WithStack(ErrInvalidExportCursor)
	}
	rest = rest[n:]
	if len(rest) != 1 {
		return exportCursorPosition{}, errors.WithStack(ErrInvalidExportCursor)
	}
	logical := rest[0]&exportCursorLogicalOrder != 0
	tag := rest[0] &^ exportCursorLogicalOrder
	if tag != exportCursorTagEmitted &&
		tag != exportCursorTagScanned &&
		tag != exportCursorTagPrunedKey &&
		tag != exportCursorTagSkippedKey {
		return exportCursorPosition{}, errors.WithStack(ErrInvalidExportCursor)
	}
	return exportCursorPosition{key: key, commitTS: commitTS, tag: tag, hasKey: true, logical: logical}, nil
}

// ValidateExportCursorForRange verifies that an export cursor decodes and
// resumes inside the supplied key interval. Skipped-key cursors are accepted
// only when they describe a key outside the interval.
func ValidateExportCursorForRange(cursor, startKey, endKey []byte) error {
	pos, err := decodeExportCursor(cursor)
	if err != nil {
		return err
	}
	return validateExportCursorPositionForRange(pos, startKey, endKey)
}

// ValidatePromotionCursorForRange verifies a promotion cursor before it is
// proposed to Raft. Promotion scans emit only accepted positions, so callers
// must not resume from sparse-scan-only cursor tags.
func ValidatePromotionCursorForRange(cursor, startKey, endKey []byte) error {
	pos, err := decodeExportCursor(cursor)
	if err != nil {
		return err
	}
	if !pos.hasKey {
		return nil
	}
	if pos.logical || pos.tag != exportCursorTagEmitted {
		return errors.WithStack(ErrInvalidExportCursor)
	}
	return validateExportCursorPositionForRange(pos, startKey, endKey)
}

func validateExportCursorPositionForRange(pos exportCursorPosition, startKey, endKey []byte) error {
	if !pos.hasKey {
		return nil
	}
	if pos.tag == exportCursorTagSkippedKey {
		opts := ExportVersionsOptions{StartKey: startKey, EndKey: endKey}
		if !exportSkippedCursorOutsideRange(opts, pos.key) {
			return errors.WithStack(ErrInvalidExportCursor)
		}
		return nil
	}
	if startKey != nil && bytes.Compare(pos.key, startKey) < 0 {
		return errors.WithStack(ErrInvalidExportCursor)
	}
	if endKey != nil && bytes.Compare(pos.key, endKey) >= 0 {
		return errors.WithStack(ErrInvalidExportCursor)
	}
	return nil
}

func decodeExportCursorForOptions(opts ExportVersionsOptions) (exportCursorPosition, error) {
	pos, err := decodeExportCursor(opts.Cursor)
	if err != nil {
		return exportCursorPosition{}, err
	}
	if pos.logical {
		return exportCursorPosition{}, ErrExportOrderChanged
	}
	if err := validateExportCursorRange(opts, pos); err != nil {
		return exportCursorPosition{}, err
	}
	return normalizeExportCursorPositionForRange(opts, pos), nil
}

func validateExportCursorRange(opts ExportVersionsOptions, pos exportCursorPosition) error {
	if !pos.hasKey {
		return nil
	}
	if pos.tag == exportCursorTagSkippedKey {
		if !exportSkippedCursorOutsideRange(opts, pos.key) {
			return errors.WithStack(ErrInvalidExportCursor)
		}
		return nil
	}
	if opts.StartKey != nil && bytes.Compare(pos.key, opts.StartKey) < 0 {
		return errors.WithStack(ErrInvalidExportCursor)
	}
	if opts.EndKey != nil && bytes.Compare(pos.key, opts.EndKey) >= 0 {
		return errors.WithStack(ErrInvalidExportCursor)
	}
	return nil
}

func exportSkippedCursorOutsideRange(opts ExportVersionsOptions, key []byte) bool {
	return (opts.StartKey != nil && bytes.Compare(key, opts.StartKey) < 0) ||
		(opts.EndKey != nil && bytes.Compare(key, opts.EndKey) >= 0)
}

func normalizeExportCursorPositionForRange(opts ExportVersionsOptions, pos exportCursorPosition) exportCursorPosition {
	if !pos.hasKey || pos.tag != exportCursorTagSkippedKey || opts.StartKey == nil {
		return pos
	}
	if bytes.Compare(pos.key, opts.StartKey) >= 0 {
		return pos
	}
	return exportCursorPosition{}
}

func normalizeExportVersionsOptions(opts ExportVersionsOptions) ExportVersionsOptions {
	if opts.EndKey != nil && len(opts.EndKey) == 0 {
		opts.EndKey = nil
	}
	if exportUsesSparseScanBudget(opts) && opts.MaxScannedBytes == 0 {
		opts.MaxScannedBytes = defaultSparseExportMaxScannedBytes
	}
	return opts
}

func exportUsesSparseScanBudget(opts ExportVersionsOptions) bool {
	return opts.ExcludeLegacyAliases || opts.AcceptKey != nil ||
		opts.AcceptVersion != nil ||
		opts.MaxCommitTSInclusive != 0 ||
		opts.MinCommitTSExclusive != 0 ||
		opts.StartKey != nil ||
		opts.EndKey != nil
}

func migrationReadyKey(jobID uint64) []byte {
	key := make([]byte, len(migrationReadyPrefix)+migrationUint64Bytes)
	copy(key, migrationReadyPrefix)
	binary.BigEndian.PutUint64(key[len(migrationReadyPrefix):], jobID)
	return key
}

func isMigrationMetadataKey(rawKey []byte) bool {
	return IsMigrationOwnershipPartitionMetadataKey(rawKey) || bytes.Equal(rawKey, migrationOwnershipMetaKeyBytes) ||
		bytes.Equal(rawKey, migrationRetiredMetaKeyBytes) ||
		bytes.Equal(rawKey, migrationAckMetaKeyBytes) ||
		bytes.Equal(rawKey, migrationHLCFloorMetaKeyBytes) ||
		bytes.Equal(rawKey, migrationPromoteMetaKeyBytes) ||
		(len(rawKey) == len(migrationReadyPrefix)+migrationUint64Bytes && bytes.HasPrefix(rawKey, []byte(migrationReadyPrefix)))
}

func encodeMigrationImportAcks(acks map[migrationAckID]migrationImportAck) []byte {
	ids := make([]migrationAckID, 0, len(acks))
	for id := range acks {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		if ids[i].jobID != ids[j].jobID {
			return ids[i].jobID < ids[j].jobID
		}
		return ids[i].bracketID < ids[j].bracketID
	})

	buf := make([]byte, 0, 1+binary.MaxVarintLen64+len(ids)*(3*migrationUint64Bytes+binary.MaxVarintLen64))
	buf = append(buf, migrationMetadataVersion)
	buf = binary.AppendUvarint(buf, lenAsUint64(len(ids)))
	for _, id := range ids {
		ack := acks[id]
		buf = binary.BigEndian.AppendUint64(buf, id.jobID)
		buf = binary.BigEndian.AppendUint64(buf, id.bracketID)
		buf = binary.BigEndian.AppendUint64(buf, ack.batchSeq)
		buf = binary.AppendUvarint(buf, lenAsUint64(len(ack.cursor)))
		buf = append(buf, ack.cursor...)
	}
	return buf
}

func decodeMigrationImportAcks(data []byte) (map[migrationAckID]migrationImportAck, bool) {
	if len(data) == 0 || data[0] != migrationMetadataVersion {
		return nil, false
	}
	rest := data[1:]
	count, n := binary.Uvarint(rest)
	if n <= 0 {
		return nil, false
	}
	rest = rest[n:]
	acks := make(map[migrationAckID]migrationImportAck)
	for i := uint64(0); i < count; i++ {
		if len(rest) < 3*migrationUint64Bytes {
			return nil, false
		}
		id := migrationAckID{
			jobID:     binary.BigEndian.Uint64(rest[:migrationUint64Bytes]),
			bracketID: binary.BigEndian.Uint64(rest[migrationUint64Bytes : 2*migrationUint64Bytes]),
		}
		ack := migrationImportAck{batchSeq: binary.BigEndian.Uint64(rest[2*migrationUint64Bytes : 3*migrationUint64Bytes])}
		rest = rest[3*migrationUint64Bytes:]
		cursorLen, n := binary.Uvarint(rest)
		if n <= 0 {
			return nil, false
		}
		rest = rest[n:]
		if cursorLen > lenAsUint64(len(rest)) {
			return nil, false
		}
		ack.cursor = bytes.Clone(rest[:cursorLen])
		rest = rest[cursorLen:]
		acks[id] = ack
	}
	return acks, len(rest) == 0
}

func encodeMigrationHLCFloors(floors map[uint64]uint64) []byte {
	jobIDs := make([]uint64, 0, len(floors))
	for jobID := range floors {
		jobIDs = append(jobIDs, jobID)
	}
	sort.Slice(jobIDs, func(i, j int) bool { return jobIDs[i] < jobIDs[j] })

	buf := make([]byte, 0, 1+binary.MaxVarintLen64+len(jobIDs)*2*migrationUint64Bytes)
	buf = append(buf, migrationMetadataVersion)
	buf = binary.AppendUvarint(buf, lenAsUint64(len(jobIDs)))
	for _, jobID := range jobIDs {
		buf = binary.BigEndian.AppendUint64(buf, jobID)
		buf = binary.BigEndian.AppendUint64(buf, floors[jobID])
	}
	return buf
}

func decodeMigrationHLCFloors(data []byte) (map[uint64]uint64, bool) {
	if len(data) == 0 || data[0] != migrationMetadataVersion {
		return nil, false
	}
	rest := data[1:]
	count, n := binary.Uvarint(rest)
	if n <= 0 {
		return nil, false
	}
	rest = rest[n:]
	floors := make(map[uint64]uint64)
	for i := uint64(0); i < count; i++ {
		if len(rest) < 2*migrationUint64Bytes {
			return nil, false
		}
		jobID := binary.BigEndian.Uint64(rest[:migrationUint64Bytes])
		floor := binary.BigEndian.Uint64(rest[migrationUint64Bytes : 2*migrationUint64Bytes])
		rest = rest[2*migrationUint64Bytes:]
		floors[jobID] = floor
	}
	return floors, len(rest) == 0
}

func encodeMigrationPromotionStates(states map[uint64]PromotionState) []byte {
	jobIDs := make([]uint64, 0, len(states))
	for jobID := range states {
		jobIDs = append(jobIDs, jobID)
	}
	sort.Slice(jobIDs, func(i, j int) bool { return jobIDs[i] < jobIDs[j] })

	buf := make([]byte, 0, 1+binary.MaxVarintLen64+len(jobIDs)*(migrationUint64Bytes+binary.MaxVarintLen64))
	buf = append(buf, migrationMetadataVersion)
	buf = binary.AppendUvarint(buf, lenAsUint64(len(jobIDs)))
	for _, jobID := range jobIDs {
		encoded := encodePromotionState(states[jobID])
		buf = binary.BigEndian.AppendUint64(buf, jobID)
		buf = binary.AppendUvarint(buf, lenAsUint64(len(encoded)))
		buf = append(buf, encoded...)
	}
	return buf
}

func decodeMigrationPromotionStates(data []byte) (map[uint64]PromotionState, bool) {
	if len(data) == 0 || data[0] != migrationMetadataVersion {
		return nil, false
	}
	rest := data[1:]
	count, n := binary.Uvarint(rest)
	if n <= 0 {
		return nil, false
	}
	rest = rest[n:]
	states := make(map[uint64]PromotionState)
	for i := uint64(0); i < count; i++ {
		if len(rest) < migrationUint64Bytes {
			return nil, false
		}
		jobID := binary.BigEndian.Uint64(rest[:migrationUint64Bytes])
		rest = rest[migrationUint64Bytes:]
		stateLen, n := binary.Uvarint(rest)
		if n <= 0 {
			return nil, false
		}
		rest = rest[n:]
		if stateLen > lenAsUint64(len(rest)) {
			return nil, false
		}
		stateEnd := int(stateLen) //nolint:gosec // bounded by len(rest) above.
		state, ok := decodePromotionState(rest[:stateEnd])
		if !ok {
			return nil, false
		}
		states[jobID] = state
		rest = rest[stateEnd:]
	}
	return states, len(rest) == 0
}

func validateImportVersion(version MVCCVersion) error {
	if err := validateControlVersionKey(version.Key, version.CommitTS); err != nil {
		return err
	}
	if IsMigrationOwnershipMetadataKey(version.Key) || IsMigrationOwnershipPartitionMetadataKey(version.Key) {
		return errors.Wrap(ErrInvalidImportVersion, "migration cannot import ownership metadata")
	}
	if bytes.Equal(version.Key, migrationRetiredMetaKeyBytes) {
		return errors.Wrap(ErrInvalidImportVersion, "migration cannot import retirement metadata")
	}
	if version.CommitTS == 0 {
		return errors.Wrap(ErrInvalidImportVersion, "migration import version has zero commit_ts")
	}
	if version.Tombstone {
		if version.ExpireAt != 0 {
			return errors.Wrap(ErrInvalidImportVersion, "migration import tombstone carries expire_at")
		}
		if len(version.Value) != 0 {
			return errors.Wrap(ErrInvalidImportVersion, "migration import tombstone carries value")
		}
		return nil
	}
	return validateValueSize(version.Value)
}

func versionExportSize(key []byte, valueLen int) uint64 {
	return lenAsUint64(len(key)) + lenAsUint64(valueLen) + exportVersionSizeOverhead
}

func lenAsUint64(n int) uint64 {
	if n <= 0 {
		return 0
	}
	return uint64(n) //nolint:gosec // slice lengths are non-negative and bounded by addressable memory.
}

func importBatchMaxTS(versions []MVCCVersion) uint64 {
	var maxTS uint64
	for _, version := range versions {
		if version.CommitTS > maxTS {
			maxTS = version.CommitTS
		}
	}
	return maxTS
}

func validateNextImportBatch(existing migrationImportAck, hasExisting bool, batchSeq uint64) (duplicate bool, err error) {
	if hasExisting {
		if batchSeq <= existing.batchSeq {
			return true, nil
		}
		if batchSeq != existing.batchSeq+1 {
			return false, errors.WithStack(ErrImportBatchGap)
		}
		return false, nil
	}
	if batchSeq != 1 {
		return false, errors.WithStack(ErrImportBatchGap)
	}
	return false, nil
}

func (s *mvccStore) ExportVersions(ctx context.Context, opts ExportVersionsOptions) (ExportVersionsResult, error) {
	opts = normalizeExportVersionsOptions(opts)
	pos, err := decodeExportCursorForOptions(opts)
	if err != nil {
		return ExportVersionsResult{}, err
	}
	if opts.MaxVersions <= 0 {
		return ExportVersionsResult{}, errors.WithStack(ErrInvalidExportBudget)
	}

	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if err := s.checkExportReadTSLocked(opts); err != nil {
		return ExportVersionsResult{}, err
	}

	return s.exportVersionsLocked(ctx, opts, pos)
}

func (s *mvccStore) exportVersionsLocked(ctx context.Context, opts ExportVersionsOptions, pos exportCursorPosition) (ExportVersionsResult, error) {
	if !opts.includeRetired {
		opts.retirement = &s.versionRetirement
		if err := opts.checkLegacyExport(); err != nil {
			return ExportVersionsResult{}, err
		}
	}
	result := newExportVersionsResult(opts.MaxVersions)
	it := s.entryTreeIterator()
	if !s.seekMemoryExportStart(&it, opts.StartKey, pos) {
		result.Done = true
		return result, nil
	}

	for ok := true; ok; ok = it.Next() {
		key, ok := it.Key().([]byte)
		if err := checkExportKey(ctx, key, ok, opts.EndKey); err != nil {
			if errors.Is(err, errExportReachedEnd) {
				result.Done = true
				result.NextCursor = nil
				return result, nil
			}
			return ExportVersionsResult{}, err
		}
		if !ok {
			continue
		}
		done, err := exportMemoryIteratorKey(ctx, opts, pos, key, it.Value(), &result)
		if err != nil || !done {
			return result, err
		}
	}
	result.Done = true
	result.NextCursor = nil
	return result, nil
}

func (s *mvccStore) checkExportReadTSLocked(opts ExportVersionsOptions) error {
	if readTSCompacted(exportRetentionReadTS(opts), s.minRetainedTS) {
		return ErrReadTSCompacted
	}
	return nil
}

func exportRetentionReadTS(opts ExportVersionsOptions) uint64 {
	if opts.ReadTS != 0 {
		return opts.ReadTS
	}
	return opts.MaxCommitTSInclusive
}

var errExportReachedEnd = errors.New("export reached end")
var errExportChunkFull = errors.New("export chunk full")

func checkExportKey(ctx context.Context, key []byte, keyOK bool, end []byte) error {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if !keyOK {
		return nil
	}
	if end != nil && bytes.Compare(key, end) >= 0 {
		return errExportReachedEnd
	}
	return nil
}

func newExportVersionsResult(maxVersions int) ExportVersionsResult {
	return ExportVersionsResult{
		Versions: make([]MVCCVersion, 0, min(maxVersions, scanResultCapacityLimit)),
	}
}

func (s *mvccStore) seekMemoryExportStart(it *treemap.Iterator, startKey []byte, pos exportCursorPosition) bool {
	if pos.hasKey {
		return seekForwardIteratorStart(it, pos.key)
	}
	return seekForwardIteratorStart(it, startKey)
}

func exportMemoryIteratorKey(
	ctx context.Context,
	opts ExportVersionsOptions,
	pos exportCursorPosition,
	key []byte,
	value any,
	result *ExportVersionsResult,
) (bool, error) {
	versions, _ := value.([]VersionedValue)
	if pos.hasKey && pos.tag == exportCursorTagPrunedKey && bytes.Equal(key, pos.key) {
		return true, nil
	}
	cursorCommitTS := uint64(0)
	if pos.hasKey && bytes.Equal(key, pos.key) {
		cursorCommitTS = pos.commitTS
	}
	return exportMemoryVersionsForKey(ctx, opts, cursorCommitTS, key, versions, result)
}

// exportPageWouldOverflow reports whether adding one more row of valueLen
// bytes would push a page that already holds rows past its byte budget.
// MaxBytes is otherwise only consulted after a row has been appended, so a
// page can overshoot it by the whole size of its last row. That overshoot is
// what pushes an otherwise ordinary page past the migration transport limit --
// a 3 MiB page followed by a 61 MiB row -- and the same cursor rebuilds the
// same page on every retry. Stopping first leaves the oversized row to start
// the next page, where it is alone and within the transport limit; a row too
// large even alone still goes through, because a page that holds nothing yet
// has to make progress.
func exportPageWouldOverflow(opts ExportVersionsOptions, result *ExportVersionsResult, key []byte, valueLen int) bool {
	if opts.MaxBytes == 0 || len(result.Versions) == 0 {
		return false
	}
	return result.ExportedBytes+versionExportSize(key, valueLen) > opts.MaxBytes
}

func finishExportIfLimited(opts ExportVersionsOptions, result *ExportVersionsResult) bool {
	return len(result.Versions) >= opts.MaxVersions ||
		(opts.MaxBytes > 0 && result.ExportedBytes >= opts.MaxBytes) ||
		(opts.MaxScannedBytes > 0 && result.ScannedBytes >= opts.MaxScannedBytes)
}

// appendMemoryExportVersion returns the cursor tag for this version and, as
// deferred, whether the page had to stop before it. AcceptVersion is called at
// most once per version here: it is not required to be a pure predicate, so
// the page-size guard sits after the filters rather than re-running them.
func appendMemoryExportVersion(
	opts ExportVersionsOptions,
	key []byte,
	version VersionedValue,
	result *ExportVersionsResult,
) (byte, bool) {
	if shouldSkipMigrationExportKey(key) {
		return exportCursorTagScanned, false
	}
	if opts.excludesExportKey(key) {
		return exportCursorTagScanned, false
	}
	if opts.MaxCommitTSInclusive != 0 && version.TS > opts.MaxCommitTSInclusive {
		return exportCursorTagScanned, false
	}
	if opts.AcceptVersion != nil && !opts.AcceptVersion(key, version.Value) {
		return exportCursorTagScanned, false
	}
	if exportPageWouldOverflow(opts, result, key, len(version.Value)) {
		return exportCursorTagScanned, true
	}
	result.Versions = append(result.Versions, MVCCVersion{
		Key:           bytes.Clone(key),
		CommitTS:      version.TS,
		Tombstone:     version.Tombstone,
		Value:         bytes.Clone(version.Value),
		KeyFamily:     opts.KeyFamily,
		ExpireAt:      version.ExpireAt,
		adoptionEpoch: version.adoptionEpoch,
	})
	result.ExportedBytes += versionExportSize(key, len(version.Value))
	result.AcceptedRows++
	return exportCursorTagEmitted, false
}

func shouldSkipMigrationExportKey(key []byte) bool {
	return bytes.HasPrefix(key, txnLockKeyPrefix)
}

func finishMemoryExportPosition(opts ExportVersionsOptions, key []byte, version VersionedValue, tag byte, result *ExportVersionsResult) bool {
	result.ScannedBytes += versionExportSize(key, len(version.Value))
	result.NextCursor = encodeExportCursor(key, version.TS, tag)
	if finishExportIfLimited(opts, result) {
		result.Done = false
		return false
	}
	return true
}

func shouldSkipMemoryVersion(cursorCommitTS uint64, version VersionedValue) bool {
	return cursorCommitTS != 0 && version.TS >= cursorCommitTS
}

// exportMemoryVersion returns (continue, deferred): deferred means the page is
// full for this version and it must start the next one.
func exportMemoryVersion(
	opts ExportVersionsOptions,
	cursorCommitTS uint64,
	key []byte,
	version VersionedValue,
	result *ExportVersionsResult,
) (bool, bool, error) {
	if shouldSkipMemoryVersion(cursorCommitTS, version) {
		return true, false, nil
	}
	retained, err := opts.reclamation.retain(version.adoptionEpoch)
	if err != nil {
		return false, false, err
	}
	if retained {
		return finishMemoryExportPosition(opts, key, version, exportCursorTagScanned, result), false, nil
	}
	if opts.retirement != nil {
		retired, err := opts.retirement.retired(key, version.Value, version.TS, version.adoptionEpoch)
		if err != nil {
			return false, false, err
		}
		if retired {
			return finishMemoryExportPosition(opts, key, version, exportCursorTagScanned, result), false, nil
		}
	}
	tag, deferred := appendMemoryExportVersion(opts, key, version, result)
	if deferred {
		return false, true, nil
	}
	return finishMemoryExportPosition(opts, key, version, tag, result), false, nil
}

func exportMemoryVersionsForKey(
	ctx context.Context,
	opts ExportVersionsOptions,
	cursorCommitTS uint64,
	key []byte,
	versions []VersionedValue,
	result *ExportVersionsResult,
) (bool, error) {
	for i := len(versions) - 1; i >= 0; i-- {
		if err := ctx.Err(); err != nil {
			return false, errors.WithStack(err)
		}
		if shouldSkipMemoryVersion(cursorCommitTS, versions[i]) {
			continue
		}
		if versions[i].TS <= opts.MinCommitTSExclusive {
			if !finishMemoryExportPosition(opts, key, versions[i], exportCursorTagPrunedKey, result) {
				return false, nil
			}
			return true, nil
		}
		cont, deferred, err := exportMemoryVersion(opts, cursorCommitTS, key, versions[i], result)
		if err != nil {
			return false, err
		}
		if deferred {
			// The page is full for this row. The cursor still points at the row
			// before it, so the next page starts here and carries it alone.
			result.Done = false
			return false, nil
		}
		if !cont {
			return !finishExportIfLimited(opts, result), nil
		}
	}
	return true, nil
}

func (s *mvccStore) ImportVersions(ctx context.Context, opts ImportVersionsOptions) (ImportVersionsResult, error) {
	if err := s.rejectMemoryEntry(ctx); err != nil {
		return ImportVersionsResult{}, err
	}
	return s.importMemoryVersions(opts, s.lookupMigrationVersion)
}

func (s *mvccStore) importMemoryVersions(opts ImportVersionsOptions, lookup migrationVersionLookup) (ImportVersionsResult, error) {
	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()
	if _, retired := s.migrationRetired[opts.JobID]; retired {
		return ImportVersionsResult{}, errors.WithStack(ErrMigrationRetired)
	}

	id := migrationAckID{jobID: opts.JobID, bracketID: opts.BracketID}
	existing, hasExisting := s.migrationAcks[id]
	duplicate, err := validateNextImportBatch(existing, hasExisting, opts.BatchSeq)
	if err != nil {
		return ImportVersionsResult{}, err
	}
	if duplicate {
		return ImportVersionsResult{AckedCursor: bytes.Clone(existing.cursor), Duplicate: true}, nil
	}

	if err := s.applyMemoryImportVersionsLocked(opts, lookup); err != nil {
		return ImportVersionsResult{}, err
	}
	batchMax := importBatchMaxTS(opts.Versions)
	if batchMax > s.lastCommitTS {
		s.lastCommitTS = batchMax
	}
	if batchMax > s.migrationHLCFloors[opts.JobID] {
		s.migrationHLCFloors[opts.JobID] = batchMax
	}
	s.migrationAcks[id] = migrationImportAck{batchSeq: opts.BatchSeq, cursor: bytes.Clone(opts.Cursor)}
	return ImportVersionsResult{AckedCursor: bytes.Clone(opts.Cursor), MaxImportedTS: batchMax}, nil
}

func (s *mvccStore) applyMemoryImportVersionsLocked(opts ImportVersionsOptions, lookup migrationVersionLookup) error {
	opts.Versions = unadoptedImportVersions(opts.Versions)
	if err := s.versionRetirement.validateMigrationImport(opts); err != nil {
		return err
	}
	for _, version := range opts.Versions {
		if err := validateImportVersion(version); err != nil {
			return err
		}
	}
	writes := opts.Versions
	if opts.AllowRetiredStaging {
		lookup = s.versionRetirement.retainedMigrationLookup(lookup)
	}
	if !opts.AllowLegacyVersionOverwrite {
		var err error
		writes, err = immutableMigrationWrites(writes, opts.LogicalKey, lookup)
		if err != nil {
			return err
		}
	}
	for _, version := range writes {
		if version.Tombstone {
			s.deleteVersionLocked(version.Key, version.CommitTS)
			continue
		}
		s.putVersionLocked(version.Key, version.Value, version.CommitTS, version.ExpireAt)
	}
	return nil
}

func (s *mvccStore) ImportVersionsRaft(ctx context.Context, opts ImportVersionsOptions) (ImportVersionsResult, error) {
	if err := s.rejectMemoryEntry(ctx); err != nil {
		return ImportVersionsResult{}, err
	}
	return s.importMemoryVersions(opts, s.lookupMigrationHead)
}

func (s *mvccStore) MigrationHLCFloor(ctx context.Context, jobID uint64) (uint64, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.MigrationHLCFloor(ctx, jobID)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	return max(s.migrationHLCFloors[jobID], s.floorOverlay[jobID]), nil
}

func (s *mvccStore) MigrationImportMetadataPresent(ctx context.Context, jobID uint64) (bool, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.MigrationImportMetadataPresent(ctx, jobID)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	if max(s.migrationHLCFloors[jobID], s.floorOverlay[jobID]) != 0 {
		return true, nil
	}
	for id := range s.migrationAcks {
		if id.jobID == jobID {
			return true, nil
		}
	}
	return false, nil
}

func (s *mvccStore) RetireMigration(ctx context.Context, jobID uint64) error {
	if err := s.rejectMemoryEntry(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	s.applyMu.Lock()
	s.mtx.Lock()
	defer s.applyMu.Unlock()
	defer s.mtx.Unlock()
	for id := range s.migrationAcks {
		if id.jobID == jobID {
			delete(s.migrationAcks, id)
		}
	}
	delete(s.migrationHLCFloors, jobID)
	delete(s.migrationPromotions, jobID)
	return nil
}

func (s *mvccStore) RetireMigrationRaft(ctx context.Context, jobID, _ uint64) error {
	return s.RetireMigration(ctx, jobID)
}

func (s *mvccStore) MigrationImportBracketPresent(ctx context.Context, job, bracket uint64) (bool, error) {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.MigrationImportBracketPresent(ctx, job, bracket)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	_, ok := s.migrationAcks[migrationAckID{jobID: job, bracketID: bracket}]
	return ok, nil
}
