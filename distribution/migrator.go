package distribution

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/fskeys"
	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const (
	MigrationFamilyUser uint32 = iota + 1
	MigrationFamilyTxnIntent
	MigrationFamilyTxnCommit
	MigrationFamilyTxnRollback
	MigrationFamilyTxnSuccess
	MigrationFamilyTxnMeta
	MigrationFamilyTxnLock
	MigrationFamilyListMeta
	MigrationFamilyListItem
	MigrationFamilyListMetaDelta
	MigrationFamilyListClaim
	MigrationFamilyRedisLegacy
	MigrationFamilyHash
	MigrationFamilySet
	MigrationFamilyZSet
	MigrationFamilyStreamMeta
	MigrationFamilyStreamEntry
	MigrationFamilyDynamoTableMeta
	MigrationFamilyDynamoTableGeneration
	MigrationFamilyDynamoItem
	MigrationFamilyDynamoGSI
	MigrationFamilySQSQueueMeta
	MigrationFamilySQSQueueGeneration
	MigrationFamilySQSQueueSequence
	MigrationFamilySQSQueueTombstone
	MigrationFamilySQSMessageData
	MigrationFamilySQSMessageVisibility
	MigrationFamilySQSMessageDedup
	MigrationFamilySQSMessageGroup
	MigrationFamilySQSMessageByAge
	MigrationFamilySQSPartitionedMessageData
	MigrationFamilySQSPartitionedMessageVisibility
	MigrationFamilySQSPartitionedMessageDedup
	MigrationFamilySQSPartitionedMessageGroup
	MigrationFamilySQSPartitionedMessageByAge
	MigrationFamilyS3BucketMeta
	MigrationFamilyS3BucketGeneration
	MigrationFamilyS3ObjectManifest
	MigrationFamilyS3UploadMeta
	MigrationFamilyS3UploadPart
	MigrationFamilyS3Blob
	MigrationFamilyS3GCUpload
	MigrationFamilyLegacyListMetaDelta
	MigrationFamilyS3ChunkRef
	// New families must be appended: these values are the migration wire
	// contract, so inserting among existing families would renumber peers.
	MigrationFamilyFilesystemChunk
	MigrationFamilyFilesystemUsage
	MigrationFamilyDynamoSnapshotSeal
	MigrationFamilyS3BucketCleanup
	MigrationFamilyS3MigrationIntent
)

const (
	migrationTxnIntentPrefix   = "!txn|int|"
	migrationTxnCommitPrefix   = "!txn|cmt|"
	migrationTxnRollbackPrefix = "!txn|rb|"
	migrationTxnSuccessPrefix  = "!txn|ok|"
	migrationTxnMetaPrefix     = "!txn|meta|"
	migrationTxnLockPrefix     = "!txn|lock|"
	// Keep this literal in sync with kv.backupTimestampFloorKey. distribution
	// cannot import kv without a cycle, and only this exact control key is
	// reserved; user keys under !txn|backup| remain migratable.
	migrationTxnBackupTimestampFloorKey   = "!txn|backup|timestamp_floor"
	migrationTxnPrepareEvidenceEnabledKey = migrationTxnMetaPrefix + "prepare_evidence/enabled"
	migrationTxnPrepareEvidenceGateKey    = migrationTxnMetaPrefix + "prepare_evidence/gate"
	migrationTxnPrepareEvidenceFloorKey   = migrationTxnMetaPrefix + "prepare_evidence/timestamp_floor"
	migrationConfigurationIndexKey        = migrationTxnMetaPrefix + "migration_configuration_index"
	migrationRedisPrefix                  = "!redis|"
	migrationHashPrefix                   = "!hs|"
	migrationSetPrefix                    = "!st|"
	migrationZSetPrefix                   = "!zs|"
	migrationDynamoMetaPrefix             = "!ddb|meta|table|"
	migrationDynamoGenPrefix              = "!ddb|meta|gen|"
	migrationDynamoItemPrefix             = "!ddb|item|"
	migrationDynamoGSIPrefix              = "!ddb|gsi|"
	migrationDynamoSealPrefix             = "!ddb|seal|"
	migrationStagedDataPrefix             = "!dist|migstage|"
)

const (
	migrationSQSQueueMetaPrefix      = "!sqs|queue|meta|"
	migrationSQSQueueGenPrefix       = "!sqs|queue|gen|"
	migrationSQSQueueSeqPrefix       = "!sqs|queue|seq|"
	migrationSQSQueueTombstonePrefix = "!sqs|queue|tombstone|"
	migrationSQSMsgDataPrefix        = "!sqs|msg|data|"
	migrationSQSMsgVisPrefix         = "!sqs|msg|vis|"
	migrationSQSMsgDedupPrefix       = "!sqs|msg|dedup|"
	migrationSQSMsgGroupPrefix       = "!sqs|msg|group|"
	migrationSQSMsgByAgePrefix       = "!sqs|msg|byage|"
	migrationSQSPartitionedSuffix    = "p|"
	migrationStagedDataJobIDBytes    = 8
	migrationStagedDataSeparator     = byte('|')
)

var (
	ErrMigrationReservedRange      = errors.New("migration range intersects reserved control prefix")
	ErrMigrationResolverOwnedRange = errors.New("catalog migration range intersects resolver-owned SQS route")
	ErrMigrationInvalidRoute       = errors.New("migration route is invalid")
	ErrMigrationDataMoveRequired   = errors.New("migration data move is not implemented")
	ErrMigrationSourceRouteChanged = errors.New("migration source route does not match split job")
)

// IsReservedControlKey reports whether key lives in a control namespace that no
// user mutation may write.
//
// Staged migration data is included in the reserved set. It is populated by the
// typed migration import/promote paths and by FSM-internal prefix-delete
// expansion, not by externally supplied RawKV mutations.
// migrationOnlyControlPrefixes are the control namespaces that no coordinator
// dispatch ever writes: they are produced solely by the typed migration
// commands (import, promote, fence). The rest of !dist| is excluded, because
// the control plane commits route and job records through the transactional
// coordinator -- SplitRange does exactly that.
var migrationOnlyControlPrefixes = [][]byte{
	[]byte(migrationStagedDataPrefix),
	[]byte("!migstage|"),
	[]byte("!migwrite|"),
	[]byte("!migfence|"),
}

// IsMigrationOnlyControlKey reports whether key belongs to a namespace that
// only the typed migration commands may write. It is the transactional apply
// path's reserved-key test: the raw path can refuse every control namespace
// because nothing legitimate writes one as a raw mutation, but the catalog
// reaches the store through a transaction, so the transactional test has to be
// the narrower one. Include the store's typed metadata namespace and exact
// migration configuration key, but not ordinary aliases of those names.
func IsMigrationOnlyControlKey(key []byte) bool {
	for _, prefix := range migrationOnlyControlPrefixes {
		if bytes.HasPrefix(key, prefix) {
			return true
		}
	}
	return bytes.Equal(key, []byte(migrationConfigurationIndexKey))
}

// MigrationOnlyControlPrefixIntersects identifies nonempty prefix deletes
// aimed at typed migration namespaces. Exact transaction-local control keys
// remain excluded by the existing transaction prefix exclusion on that path.
func MigrationOnlyControlPrefixIntersects(prefix []byte) bool {
	if len(prefix) == 0 {
		return false
	}
	for _, reserved := range migrationOnlyControlPrefixes {
		if bytes.HasPrefix(prefix, reserved) || bytes.HasPrefix(reserved, prefix) {
			return true
		}
	}
	return false
}

func IsReservedControlKey(key []byte) bool {
	return reservedControlPrefixIntersects(key, bytes.HasPrefix)
}

// ReservedControlPrefixIntersects reports whether a DEL_PREFIX over prefix is
// aimed at a control namespace, either because the prefix sits inside one or
// because it is a partial spelling of one.
//
// An empty prefix is exempt. That is the whole-keyspace flush, an operation the
// caller asked for deliberately, and refusing it would break FLUSHDB. Keeping
// control keys out of a flush needs the store's prefix-exclusion argument to
// accept more than the one transaction prefix it takes today, which is a
// separate change.
func ReservedControlPrefixIntersects(prefix []byte) bool {
	if len(prefix) == 0 {
		return false
	}
	return reservedControlPrefixIntersects(prefix, func(a, b []byte) bool {
		return bytes.HasPrefix(a, b) || bytes.HasPrefix(b, a)
	})
}

func reservedControlPrefixIntersects(key []byte, match func(key, reserved []byte) bool) bool {
	for _, reserved := range migrationReservedControlPrefixes {
		if match(key, reserved) {
			return true
		}
	}
	return false
}

var migrationReservedControlPrefixes = [][]byte{
	[]byte("!dist|"),
	[]byte("!migstage|"),
	[]byte("!migwrite|"),
	[]byte("!migfence|"),
}

var migrationInternalFamilyPrefixes = [][]byte{
	[]byte(migrationTxnLockPrefix),
	[]byte(migrationTxnIntentPrefix),
	[]byte(migrationTxnCommitPrefix),
	[]byte(migrationTxnRollbackPrefix),
	[]byte(migrationTxnSuccessPrefix),
	[]byte(migrationTxnMetaPrefix),
	[]byte(store.ListMetaDeltaPrefix),
	[]byte(store.LegacyListMetaDeltaPrefix),
	[]byte(store.ListClaimPrefix),
	[]byte(store.ListMetaPrefix),
	[]byte(store.ListItemPrefix),
	[]byte(migrationRedisPrefix),
	[]byte(migrationHashPrefix),
	[]byte(migrationSetPrefix),
	[]byte(migrationZSetPrefix),
	[]byte(store.StreamMetaPrefix),
	[]byte(store.StreamEntryPrefix),
	[]byte(migrationDynamoMetaPrefix),
	[]byte(migrationDynamoGenPrefix),
	[]byte(migrationDynamoItemPrefix),
	[]byte(migrationDynamoGSIPrefix),
	[]byte(migrationDynamoSealPrefix),
	[]byte(migrationSQSQueueMetaPrefix),
	[]byte(migrationSQSQueueGenPrefix),
	[]byte(migrationSQSQueueSeqPrefix),
	[]byte(migrationSQSQueueTombstonePrefix),
	[]byte(migrationSQSMsgDataPrefix),
	[]byte(migrationSQSMsgVisPrefix),
	[]byte(migrationSQSMsgDedupPrefix),
	[]byte(migrationSQSMsgGroupPrefix),
	[]byte(migrationSQSMsgByAgePrefix),
	[]byte(s3keys.BucketMetaPrefix),
	[]byte(s3keys.BucketGenerationPrefix),
	[]byte(s3keys.BucketCleanupPrefix),
	[]byte(s3keys.ObjectManifestPrefix),
	[]byte(s3keys.UploadMetaPrefix),
	[]byte(s3keys.UploadPartPrefix),
	[]byte(s3keys.BlobPrefix),
	[]byte(s3keys.ChunkRefPrefix),
	[]byte(s3keys.GCUploadPrefix),
	// Every family bracket's prefix belongs here so the user bracket does not
	// also export those rows. A filesystem-chunk route interval can span both
	// the raw !fs|chk| key and its normalized !fs|route|chk| route, and both
	// route filters accept the row, so omitting this exported every chunk
	// version twice under two bracket IDs.
	// Chunk blob payloads are peer-local: they are written straight to the
	// receiving node's Pebble instead of through Raft, and peers pull them by
	// digest over S3BlobFetch when they apply the matching chunkref. They are
	// also content-addressed, so one row backs every object whose chunk hashes
	// the same -- including objects whose route keys are not moving. Exporting
	// them under the user bracket would both forge a Raft-replicated copy of
	// state that is deliberately off the log and let the source cleanup drop
	// blobs unmigrated objects still dereference. They are excluded here with
	// no family bracket of their own: the blob transport, not the migrator,
	// puts them on the target's nodes.
	[]byte(s3keys.ChunkBlobPrefix),
	fskeys.ChunkAllPrefix(),
	fskeys.UsageRouteAllPrefix(),
}

const migrationV4CommitFenceKey = migrationTxnMetaPrefix + "commit_ts_fence/enabled"

var migrationV4ExactKeys = append([][]byte{[]byte(migrationV4CommitFenceKey)}, migrationInternalExactKeys...)

var migrationInternalExactKeys = [][]byte{
	[]byte(migrationTxnBackupTimestampFloorKey),
	[]byte(migrationTxnPrepareEvidenceEnabledKey),
	[]byte(migrationTxnPrepareEvidenceGateKey),
	[]byte(migrationTxnPrepareEvidenceFloorKey),
	[]byte(migrationConfigurationIndexKey),
}

// MigrationBracket is a raw MVCC export or drain slice used by the migrator.
type MigrationBracket struct {
	BracketID             uint64
	Family                uint32
	Start                 []byte
	End                   []byte
	ExcludePrefixes       [][]byte
	ExcludeKnownInternal  bool
	DrainOnly             bool
	RequiresRouteKeyCheck bool
	RequiresDecodedS3     bool
	// V4 also exports publicly writable suffixes of the modern delta prefix.
	includeRawListDelta bool
	excludeCommitFence  bool
	ownerOnlyS3         bool
}

func (b MigrationBracket) Clone() MigrationBracket {
	b.Start, b.End = bytes.Clone(b.Start), bytes.Clone(b.End)
	if b.ExcludePrefixes != nil {
		b.ExcludePrefixes = cloneByteSlices(b.ExcludePrefixes)
	}
	return b
}

// MigrationV4Disposition is part of the catalog split protocol. Only export
// entries have page streams. Drain and resolver exclusions remain in the
// manifest even when no data exists in the physical interval.
type MigrationV4Disposition byte

const (
	MigrationV4Export MigrationV4Disposition = iota + 1
	MigrationV4DrainedLocks
	MigrationV4ResolverExcluded
)

type MigrationV4ManifestEntry struct {
	MigrationBracket
	Disposition MigrationV4Disposition
}

// MigrationV4Manifest keeps planner order, including the lock bracket.
// Accessors return detached entries so neither participant can mutate it.
type MigrationV4Manifest struct {
	entries []MigrationV4ManifestEntry
	digest  [sha256.Size]byte
}

func (m MigrationV4Manifest) Digest() [sha256.Size]byte { return m.digest }

func (m MigrationV4Manifest) Entries() []MigrationV4ManifestEntry {
	out := make([]MigrationV4ManifestEntry, len(m.entries))
	for i, entry := range m.entries {
		entry.MigrationBracket = entry.Clone()
		out[i] = entry
	}
	return out
}

func PlanMigrationV4Manifest(routeStart, routeEnd []byte) (MigrationV4Manifest, error) {
	if err := ValidateSplitMigrationRouteRange(routeStart, routeEnd); err != nil {
		return MigrationV4Manifest{}, err
	}
	plan, err := PlanMigrationBrackets(routeStart, routeEnd)
	if err != nil {
		return MigrationV4Manifest{}, err
	}
	m := MigrationV4Manifest{}
	// V4 checkpoints include object recovery state. Keep the persisted
	// export and cleanup indexes of earlier migration protocols intact.
	intent := []byte(s3keys.MigrationIntentPrefix)
	plan[0].ExcludePrefixes = append(plan[0].ExcludePrefixes, intent)
	plan = append(plan, MigrationBracket{
		BracketID: uint64(MigrationFamilyS3MigrationIntent), Family: MigrationFamilyS3MigrationIntent,
		Start: intent, End: prefixScanEnd(intent), RequiresRouteKeyCheck: true,
	}, dynamoSealBracket())
	// Version the implicit selector semantics (including decoded bucket
	// ownership, value-aware alias selection and wrapped SQS exclusion).
	data := []byte("migration/v4/catalog-split-manifest/3\x00")
	field := func(v []byte) {
		data = binary.AppendUvarint(data, uint64(len(v)))
		data = append(data, v...)
	}
	field(routeStart)
	field(routeEnd)
	for _, list := range [][][]byte{migrationInternalFamilyPrefixes, migrationV4ExactKeys} {
		data = binary.AppendUvarint(data, uint64(len(list)))
		for _, key := range list {
			field(key)
		}
	}
	data = binary.AppendUvarint(data, uint64(len(plan)))
	for _, b := range plan {
		b.includeRawListDelta = b.Family == MigrationFamilyListMetaDelta
		b.excludeCommitFence = b.Family == MigrationFamilyTxnMeta
		if b.excludeCommitFence {
			// Bind the exclusion of this replica-local index into the manifest digest.
			b.ExcludePrefixes = append(b.ExcludePrefixes, []byte(store.RedisKeyIndexPrefix))
		}
		b.ownerOnlyS3 = b.RequiresDecodedS3
		disposition := migrationV4Disposition(b.Family)
		m.entries = append(m.entries, MigrationV4ManifestEntry{b, disposition})
		data = binary.BigEndian.AppendUint64(data, b.BracketID)
		data = binary.BigEndian.AppendUint32(data, b.Family)
		data = append(data, byte(disposition))
		field(b.Start)
		field(b.End)
		for _, flag := range []bool{b.ExcludeKnownInternal, b.DrainOnly, b.RequiresRouteKeyCheck, b.RequiresDecodedS3, b.includeRawListDelta} {
			if flag {
				data = append(data, 1)
			} else {
				data = append(data, 0)
			}
		}
		data = binary.AppendUvarint(data, uint64(len(b.ExcludePrefixes)))
		for _, prefix := range b.ExcludePrefixes {
			field(prefix)
		}
	}
	m.digest = sha256.Sum256(data)
	return m, nil
}

func migrationV4Disposition(family uint32) MigrationV4Disposition {
	switch family {
	case MigrationFamilyTxnLock:
		return MigrationV4DrainedLocks
	case MigrationFamilySQSPartitionedMessageData, MigrationFamilySQSPartitionedMessageVisibility,
		MigrationFamilySQSPartitionedMessageDedup, MigrationFamilySQSPartitionedMessageGroup,
		MigrationFamilySQSPartitionedMessageByAge:
		return MigrationV4ResolverExcluded
	default:
		return MigrationV4Export
	}
}

// PlanMigrationBrackets returns the full M2 migration plan, including the
// drain-only transaction lock bracket. Data export callers should use
// PlanExportBrackets, which omits drain-only control state.
func PlanMigrationBrackets(routeStart, routeEnd []byte) ([]MigrationBracket, error) {
	routeEnd = normalizeMigrationRouteEnd(routeEnd)
	if err := ValidateMigrationRouteRange(routeStart, routeEnd); err != nil {
		return nil, err
	}

	brackets := []MigrationBracket{
		{
			BracketID:             uint64(MigrationFamilyUser),
			Family:                MigrationFamilyUser,
			Start:                 CloneBytes(routeStart),
			End:                   CloneBytes(routeEnd),
			ExcludeKnownInternal:  true,
			RequiresRouteKeyCheck: true,
		},
	}
	brackets = append(brackets, migrationFamilyBrackets()...)
	return brackets, nil
}

// PlanExportBrackets returns the data-copy bracket plan. Intent locks are
// deliberately absent because the source drains them route-faithfully before
// cutover and the target must not materialize in-flight intents as data.
func PlanExportBrackets(routeStart, routeEnd []byte) ([]MigrationBracket, error) {
	brackets, err := PlanMigrationBrackets(routeStart, routeEnd)
	if err != nil {
		return nil, err
	}
	out := make([]MigrationBracket, 0, len(brackets))
	for _, bracket := range brackets {
		if bracket.DrainOnly {
			continue
		}
		out = append(out, bracket)
	}
	return out, nil
}

// PlanCleanupBrackets preserves export-plan cursor indexes and appends OCC
// seals. Seals are local conflict witnesses, not snapshot data to import.
func PlanCleanupBrackets(routeStart, routeEnd []byte) ([]MigrationBracket, error) {
	brackets, err := PlanExportBrackets(routeStart, routeEnd)
	if err != nil {
		return nil, err
	}
	return append(brackets, dynamoSealBracket()), nil
}

func dynamoSealBracket() MigrationBracket {
	start := []byte(migrationDynamoSealPrefix)
	return MigrationBracket{
		BracketID: uint64(MigrationFamilyDynamoSnapshotSeal), Family: MigrationFamilyDynamoSnapshotSeal,
		Start: start, End: prefixScanEnd(start), RequiresRouteKeyCheck: true,
	}
}

// SplitJobBracketProgressForPlan creates durable per-bracket resume state for
// a SplitJob phase.
func SplitJobBracketProgressForPlan(brackets []MigrationBracket, phase SplitJobExportPhase) []SplitJobBracketProgress {
	out := make([]SplitJobBracketProgress, 0, len(brackets))
	for _, bracket := range brackets {
		if bracket.DrainOnly {
			continue
		}
		out = append(out, SplitJobBracketProgress{
			BracketID:   bracket.BracketID,
			Family:      bracket.Family,
			ExportPhase: phase,
		})
	}
	return out
}

// ContainsRawKey reports whether rawKey is inside the bracket's raw scan
// interval after applying bracket-local exclusions. ExportSelection and
// ContainsRoutedVersion additionally enforce ownership.
func (b MigrationBracket) ContainsRawKey(rawKey []byte) bool {
	exactKeys := migrationInternalExactKeys
	if b.excludeCommitFence {
		exactKeys = migrationV4ExactKeys
	}
	if store.IsReplicatedControlKey(rawKey) || hasAnyExactKey(rawKey, exactKeys) {
		return false
	}
	if bytes.Compare(rawKey, b.Start) < 0 {
		return false
	}
	if len(b.End) > 0 && bytes.Compare(rawKey, b.End) >= 0 {
		return false
	}
	if !b.containsFamilyShape(rawKey) {
		return false
	}
	if b.ExcludeKnownInternal && IsMigrationKnownInternalKey(rawKey) {
		return false
	}
	return !hasAnyPrefix(rawKey, b.ExcludePrefixes)
}

// MigrationExportSelection describes a physical scan and its ownership filters.
type MigrationExportSelection struct {
	Start, End    []byte
	AcceptKey     func([]byte) bool
	AcceptVersion func([]byte, []byte) bool
}

// ExportSelection derives routing from the family, even for callers that
// supplied only a wire interval. Ordinary keys use the source group's resolver.
func (b MigrationBracket) ExportSelection(routeStart, routeEnd []byte, owns func([]byte) bool) MigrationExportSelection {
	routeStart, routeEnd = bytes.Clone(routeStart), bytes.Clone(routeEnd)
	b.Start, b.End = b.exportScanBounds(routeStart, routeEnd)
	b.ExcludePrefixes = cloneByteSlices(b.ExcludePrefixes)
	b.ExcludeKnownInternal = b.ExcludeKnownInternal || b.Family == MigrationFamilyUser
	b.RequiresRouteKeyCheck, b.RequiresDecodedS3 = migrationBracketRouteCheck(b.Family)
	selection := MigrationExportSelection{Start: b.Start, End: b.End}
	switch {
	case b.Family == MigrationFamilyLegacyListMetaDelta:
		selection.AcceptKey = b.ContainsRawKey
		selection.AcceptVersion = func(key, value []byte) bool {
			return b.ContainsRoutedVersion(key, value, routeStart, routeEnd, nil)
		}
	case b.RequiresDecodedS3:
		selection.AcceptKey = func(key []byte) bool {
			return b.ContainsRoutedKey(key, routeStart, routeEnd, nil)
		}
	default:
		selection.AcceptKey = func(key []byte) bool {
			return b.ContainsRawKey(key) && owns != nil && owns(key)
		}
	}
	return selection
}

func (b MigrationBracket) exportScanBounds(routeStart, routeEnd []byte) ([]byte, []byte) {
	start := bytes.Clone(b.Start)
	end := bytes.Clone(b.End)
	switch b.Family {
	case MigrationFamilyFilesystemChunk:
		if bytes.HasPrefix(start, fskeys.ChunkAllPrefix()) {
			return start, end
		}
		if scanStart, scanEnd, ok := filesystemChunkExportScanBounds(routeStart, routeEnd); ok {
			return scanStart, scanEnd
		}
		return fskeys.ChunkAllPrefix(), prefixScanEnd(fskeys.ChunkAllPrefix())
	case MigrationFamilyFilesystemUsage:
		if bytes.HasPrefix(start, fskeys.UsageRouteAllPrefix()) {
			return start, end
		}
		return filesystemUsageExportScanBounds(routeStart, routeEnd)
	default:
		return start, end
	}
}

func filesystemChunkExportScanBounds(routeStart, routeEnd []byte) ([]byte, []byte, bool) {
	routePrefix := fskeys.ChunkRouteAllPrefix()
	routeDomainEnd := prefixScanEnd(routePrefix)
	if !rangesIntersect(routeStart, routeEnd, routePrefix, routeDomainEnd) {
		return fskeys.ChunkAllPrefix(), fskeys.ChunkAllPrefix(), true
	}
	rawPrefix := fskeys.ChunkAllPrefix()
	rawDomainEnd := prefixScanEnd(rawPrefix)
	start := rawPrefix
	if len(routeStart) > 0 && bytes.Compare(routeStart, routePrefix) > 0 {
		if !bytes.HasPrefix(routeStart, routePrefix) {
			return nil, nil, false
		}
		start = append(bytes.Clone(rawPrefix), routeStart[len(routePrefix):]...)
	}
	end := rawDomainEnd
	if len(routeEnd) > 0 && bytes.Compare(routeEnd, routeDomainEnd) < 0 {
		if bytes.Compare(routeEnd, routePrefix) <= 0 {
			return rawPrefix, rawPrefix, true
		}
		if !bytes.HasPrefix(routeEnd, routePrefix) {
			return nil, nil, false
		}
		end = append(bytes.Clone(rawPrefix), routeEnd[len(routePrefix):]...)
	}
	return bytes.Clone(start), bytes.Clone(end), true
}

func filesystemUsageExportScanBounds(routeStart, routeEnd []byte) ([]byte, []byte) {
	start := fskeys.UsageRouteAllPrefix()
	if len(routeStart) > 0 {
		start = fskeys.UsageRouteKey(routeStart)
	}
	end := prefixScanEnd(fskeys.UsageRouteAllPrefix())
	if len(routeEnd) > 0 {
		end = fskeys.UsageRouteKey(routeEnd)
	}
	return start, end
}

// ContainsRoutedKey applies both the bracket's raw family interval and its
// route ownership predicate. S3 bucket-level auxiliary rows do not encode an
// object route key, so they are matched by raw key or bucket route start.
func (b MigrationBracket) ContainsRoutedKey(rawKey, routeStart, routeEnd []byte, routeKey func([]byte) []byte) bool {
	return b.ContainsRoutedVersion(rawKey, nil, routeStart, routeEnd, routeKey)
}

// ContainsRoutedVersion is the value-aware variant of ContainsRoutedKey. It is
// needed for legacy list metadata because old delta keys overlap byte-for-byte
// with base metadata keys whose user key begins with "d|".
func (b MigrationBracket) ContainsRoutedVersion(rawKey, value, routeStart, routeEnd []byte, routeKey func([]byte) []byte) bool {
	if !b.ContainsRawKey(rawKey) {
		return false
	}
	routeEnd = normalizeMigrationRouteEnd(routeEnd)
	if b.RequiresDecodedS3 {
		return b.containsDecodedS3Route(rawKey, routeStart, routeEnd)
	}
	if b.Family == MigrationFamilyLegacyListMetaDelta {
		return b.containsLegacyListMetaDeltaRoute(rawKey, value, routeStart, routeEnd)
	}
	if !b.RequiresRouteKeyCheck {
		return true
	}
	if routeKey == nil {
		return false
	}
	return routeKeyInRange(routeKey(rawKey), routeStart, routeEnd)
}

func (b MigrationBracket) containsLegacyListMetaDeltaRoute(rawKey, value, routeStart, routeEnd []byte) bool {
	if value == nil {
		return routeKeyInRange(store.ExtractListUserKey(rawKey), routeStart, routeEnd) ||
			routeKeyInRange(store.ExtractLegacyListUserKeyFromDelta(rawKey), routeStart, routeEnd)
	}
	if value != nil && !store.IsListMetaDeltaValue(value) {
		return routeKeyInRange(store.ExtractListUserKey(rawKey), routeStart, routeEnd)
	}
	return routeKeyInRange(store.ExtractLegacyListUserKeyFromDelta(rawKey), routeStart, routeEnd)
}

func (b MigrationBracket) containsFamilyShape(rawKey []byte) bool {
	switch b.Family {
	case MigrationFamilyListMetaDelta:
		return b.includeRawListDelta || store.ExtractListUserKeyFromDelta(rawKey) != nil
	case MigrationFamilyLegacyListMetaDelta:
		return store.ExtractLegacyListUserKeyFromDelta(rawKey) != nil
	case MigrationFamilyListMeta:
		return store.ExtractListUserKeyFromDelta(rawKey) == nil &&
			store.ExtractLegacyListUserKeyFromDelta(rawKey) == nil
	default:
		return true
	}
}

// MigrationStagedDataKey returns the target-local shadow key used while a
// cross-group split imports data before CUTOVER/promotion.
func MigrationStagedDataKey(jobID uint64, rawKey []byte) []byte {
	key := make([]byte, len(migrationStagedDataPrefix)+migrationStagedDataJobIDBytes+1+len(rawKey))
	copy(key, migrationStagedDataPrefix)
	binary.BigEndian.PutUint64(key[len(migrationStagedDataPrefix):], jobID)
	key[len(migrationStagedDataPrefix)+migrationStagedDataJobIDBytes] = migrationStagedDataSeparator
	copy(key[len(migrationStagedDataPrefix)+migrationStagedDataJobIDBytes+1:], rawKey)
	return key
}

// MigrationStagedDataKeyPrefix returns the prefix covering all staged data for
// one migration job.
func MigrationStagedDataKeyPrefix(jobID uint64) []byte {
	return MigrationStagedDataKey(jobID, nil)
}

// MigrationStagedDataScanPrefix covers staged rows from every migration job.
func MigrationStagedDataScanPrefix() []byte {
	return []byte(migrationStagedDataPrefix)
}

func IsMigrationStagedDataKey(key []byte) bool {
	return len(key) >= len(migrationStagedDataPrefix)+migrationStagedDataJobIDBytes+1 &&
		bytes.HasPrefix(key, []byte(migrationStagedDataPrefix)) &&
		key[len(migrationStagedDataPrefix)+migrationStagedDataJobIDBytes] == migrationStagedDataSeparator
}

func MigrationStagedDataKeyParts(key []byte) (uint64, []byte, bool) {
	if !IsMigrationStagedDataKey(key) {
		return 0, nil, false
	}
	jobID := binary.BigEndian.Uint64(key[len(migrationStagedDataPrefix):])
	rawKey := bytes.Clone(key[len(migrationStagedDataPrefix)+migrationStagedDataJobIDBytes+1:])
	return jobID, rawKey, true
}

func (b MigrationBracket) containsDecodedS3Route(rawKey, routeStart, routeEnd []byte) bool {
	if b.ownerOnlyS3 {
		return b.ContainsS3BucketOwner(rawKey, routeStart, routeEnd)
	}
	bucket, ok := b.decodedS3Bucket(rawKey)
	if !ok {
		return false
	}
	if routeKeyInRange(rawKey, routeStart, routeEnd) {
		return true
	}
	return S3BucketAuxiliaryRouteSelected(bucket, routeStart, routeEnd)
}

// ContainsS3BucketOwner checks only the decoded bucket owner for a V4
// auxiliary bracket. Earlier protocols also accept the physical interval.
func (b MigrationBracket) ContainsS3BucketOwner(rawKey, routeStart, routeEnd []byte) bool {
	bucket, ok := b.decodedS3Bucket(rawKey)
	return ok && S3BucketAuxiliaryRouteSelected(bucket, routeStart, routeEnd)
}

// S3BucketAuxiliaryRouteSelected reports whether the slice [routeStart,routeEnd)
// is the OWNER of a bucket's auxiliary rows -- its metadata and generation keys.
//
// Ownership is point containment of the bucket's route start, not intersection.
// A split inside a bucket's route interval leaves that bucket's auxiliary rows
// with the preceding slice, so exactly one slice claims them. Intersection would
// let every slice overlapping the bucket claim the same rows, which duplicates
// them on export and -- far worse -- lets CLEANUP delete rows a moving slice
// never exported and does not own.
//
// This is the single definition. adapter's export filter and the migration
// bracket both route through it precisely so they cannot drift apart again:
// export and cleanup disagreeing about ownership is silent data loss.
func S3BucketAuxiliaryRouteSelected(bucket string, routeStart, routeEnd []byte) bool {
	bucketRouteStart := s3keys.RoutePrefixForBucketAnyGeneration(bucket)
	return routeKeyInRange(bucketRouteStart, routeStart, normalizeMigrationRouteEnd(routeEnd))
}

func (b MigrationBracket) decodedS3Bucket(rawKey []byte) (string, bool) {
	switch b.Family {
	case MigrationFamilyS3BucketMeta:
		return s3keys.ParseBucketMetaKey(rawKey)
	case MigrationFamilyS3BucketGeneration:
		return s3keys.ParseBucketGenerationKey(rawKey)
	case MigrationFamilyS3BucketCleanup:
		bucket, _, ok := s3keys.ParseBucketCleanupKey(rawKey)
		return bucket, ok
	default:
		return "", false
	}
}

func routeKeyInRange(routeKey, routeStart, routeEnd []byte) bool {
	if routeKey == nil {
		return false
	}
	if bytes.Compare(routeKey, routeStart) < 0 {
		return false
	}
	return len(routeEnd) == 0 || bytes.Compare(routeKey, routeEnd) < 0
}

// InitializeSplitJobPlan validates the source route and seeds the job's
// bracket progress for the moving right child [SplitKey, source.End).
func InitializeSplitJobPlan(job SplitJob, source RouteDescriptor, nowMs int64) (SplitJob, error) {
	if err := validateSplitJobSource(job, source); err != nil {
		return SplitJob{}, err
	}
	routeStart := CloneBytes(job.SplitKey)
	routeEnd := CloneBytes(normalizeMigrationRouteEnd(source.End))
	if job.TargetGroupID != source.GroupID {
		if err := ValidateSplitMigrationRouteRange(routeStart, routeEnd); err != nil {
			return SplitJob{}, err
		}
	}
	brackets, err := PlanExportBrackets(routeStart, routeEnd)
	if err != nil {
		return SplitJob{}, err
	}

	out := CloneSplitJob(job)
	if out.SourceGroupID == 0 {
		// The source side keeps this group for the life of the job. Recording it
		// now is the only durable handle on it: the sibling route it would
		// otherwise be read back from is replaced by grandchildren as soon as the
		// source child is split again, which SplitRange permits because that split
		// is disjoint from the moving range.
		out.SourceGroupID = source.GroupID
	}
	if out.Phase == SplitJobPhaseNone {
		out.Phase = SplitJobPhasePlanned
	}
	if len(out.BracketProgress) == 0 {
		out.BracketProgress = SplitJobBracketProgressForPlan(brackets, SplitJobExportPhaseBackfill)
	}
	if out.StartedAtMs == 0 {
		out.StartedAtMs = nowMs
	}
	out.UpdatedAtMs = nowMs
	return out, nil
}

// AdvanceSameGroupNoop completes the PR4 same-group path without attempting
// data movement. Cross-group data copy is added by later M2 PRs.
func AdvanceSameGroupNoop(job SplitJob, source RouteDescriptor, nowMs int64) (SplitJob, error) {
	planned, err := InitializeSplitJobPlan(job, source, nowMs)
	if err != nil {
		return SplitJob{}, err
	}
	if planned.TargetGroupID != source.GroupID {
		return SplitJob{}, errors.WithStack(ErrMigrationDataMoveRequired)
	}

	planned.Phase = SplitJobPhaseDone
	planned.TargetPromotionDone = true
	planned.PromotionCompletedTS = migrationWallMillisToUint64(nowMs)
	planned.UpdatedAtMs = nowMs
	planned.TerminalAtMs = nowMs
	for i := range planned.BracketProgress {
		planned.BracketProgress[i].Done = true
	}
	return planned, nil
}

// MigrationKnownInternalPrefixes returns the concrete internal data/control
// prefixes that the user bracket must exclude. It intentionally does not
// include broad umbrellas such as !txn|, !ddb|, !sqs|, !s3|, or !stream|.
func MigrationKnownInternalPrefixes() [][]byte {
	return cloneByteSlices(migrationInternalFamilyPrefixes)
}

// IsMigrationKnownInternalKey reports whether a raw key belongs to a concrete
// internal family owned by an explicit export bracket, by the txn-lock drain,
// or by a peer-local store that the migrator must not export at all.
func IsMigrationKnownInternalKey(key []byte) bool {
	return hasAnyPrefix(key, migrationInternalFamilyPrefixes) ||
		hasAnyExactKey(key, migrationInternalExactKeys)
}

// MigrationScanTouchesInternalKeys reports whether physical scan bounds
// can include keys owned by a disjoint logical route.
func MigrationScanTouchesInternalKeys(start, end []byte) bool {
	for _, prefix := range migrationInternalFamilyPrefixes {
		if scanTouchesPrefix(start, end, prefix) {
			return true
		}
	}
	return scanTouchesPrefix(start, end, []byte(s3keys.MigrationIntentPrefix))
}

func scanTouchesPrefix(start, end, prefix []byte) bool {
	return (len(end) == 0 || bytes.Compare(end, prefix) > 0) &&
		(bytes.Compare(start, prefix) < 0 || bytes.HasPrefix(start, prefix))
}

// ValidateMigrationRouteRange rejects route intervals that intersect reserved
// distribution/migration control namespaces.
func ValidateMigrationRouteRange(routeStart, routeEnd []byte) error {
	if len(routeEnd) > 0 && bytes.Compare(routeStart, routeEnd) >= 0 {
		return errors.WithStack(ErrMigrationInvalidRoute)
	}
	for _, prefix := range migrationReservedControlPrefixes {
		if rangesIntersect(routeStart, routeEnd, prefix, prefixScanEnd(prefix)) {
			return errors.WithStack(ErrMigrationReservedRange)
		}
	}
	return nil
}

// ValidateSplitMigrationRouteRange keeps catalog cutover away from the SQS
// partition resolver's ownership domain. A catalog migration cannot update its
// partition map, so even a temporary catalog fence would stop still-owned rows.
func ValidateSplitMigrationRouteRange(routeStart, routeEnd []byte) error {
	if err := ValidateMigrationRouteRange(routeStart, routeEnd); err != nil {
		return err
	}
	if routeKeyInRange([]byte("!sqs|route|global"), routeStart, routeEnd) {
		return errors.WithStack(ErrMigrationResolverOwnedRange)
	}
	return nil
}

func migrationFamilyBrackets() []MigrationBracket {
	defs := []struct {
		family          uint32
		prefix          string
		drainOnly       bool
		excludePrefixes []string
	}{
		{family: MigrationFamilyTxnLock, prefix: migrationTxnLockPrefix, drainOnly: true},
		{family: MigrationFamilyTxnIntent, prefix: migrationTxnIntentPrefix},
		{family: MigrationFamilyTxnCommit, prefix: migrationTxnCommitPrefix},
		{family: MigrationFamilyTxnRollback, prefix: migrationTxnRollbackPrefix},
		{family: MigrationFamilyTxnSuccess, prefix: migrationTxnSuccessPrefix},
		{family: MigrationFamilyTxnMeta, prefix: migrationTxnMetaPrefix},
		{family: MigrationFamilyListMetaDelta, prefix: store.ListMetaDeltaPrefix},
		{family: MigrationFamilyLegacyListMetaDelta, prefix: store.LegacyListMetaDeltaPrefix},
		{family: MigrationFamilyListClaim, prefix: store.ListClaimPrefix},
		{family: MigrationFamilyListMeta, prefix: store.ListMetaPrefix},
		{family: MigrationFamilyListItem, prefix: store.ListItemPrefix},
		{family: MigrationFamilyRedisLegacy, prefix: migrationRedisPrefix},
		{family: MigrationFamilyHash, prefix: migrationHashPrefix},
		{family: MigrationFamilySet, prefix: migrationSetPrefix},
		{family: MigrationFamilyZSet, prefix: migrationZSetPrefix},
		{family: MigrationFamilyStreamMeta, prefix: store.StreamMetaPrefix},
		{family: MigrationFamilyStreamEntry, prefix: store.StreamEntryPrefix},
		{family: MigrationFamilyDynamoTableMeta, prefix: migrationDynamoMetaPrefix},
		{family: MigrationFamilyDynamoTableGeneration, prefix: migrationDynamoGenPrefix},
		{family: MigrationFamilyDynamoItem, prefix: migrationDynamoItemPrefix},
		{family: MigrationFamilyDynamoGSI, prefix: migrationDynamoGSIPrefix},
		{family: MigrationFamilySQSQueueMeta, prefix: migrationSQSQueueMetaPrefix},
		{family: MigrationFamilySQSQueueGeneration, prefix: migrationSQSQueueGenPrefix},
		{family: MigrationFamilySQSQueueSequence, prefix: migrationSQSQueueSeqPrefix},
		{family: MigrationFamilySQSQueueTombstone, prefix: migrationSQSQueueTombstonePrefix},
		{family: MigrationFamilySQSMessageData, prefix: migrationSQSMsgDataPrefix, excludePrefixes: []string{migrationSQSMsgDataPrefix + migrationSQSPartitionedSuffix}},
		{family: MigrationFamilySQSMessageVisibility, prefix: migrationSQSMsgVisPrefix, excludePrefixes: []string{migrationSQSMsgVisPrefix + migrationSQSPartitionedSuffix}},
		{family: MigrationFamilySQSMessageDedup, prefix: migrationSQSMsgDedupPrefix, excludePrefixes: []string{migrationSQSMsgDedupPrefix + migrationSQSPartitionedSuffix}},
		{family: MigrationFamilySQSMessageGroup, prefix: migrationSQSMsgGroupPrefix, excludePrefixes: []string{migrationSQSMsgGroupPrefix + migrationSQSPartitionedSuffix}},
		{family: MigrationFamilySQSMessageByAge, prefix: migrationSQSMsgByAgePrefix, excludePrefixes: []string{migrationSQSMsgByAgePrefix + migrationSQSPartitionedSuffix}},
		{family: MigrationFamilySQSPartitionedMessageData, prefix: migrationSQSMsgDataPrefix + migrationSQSPartitionedSuffix},
		{family: MigrationFamilySQSPartitionedMessageVisibility, prefix: migrationSQSMsgVisPrefix + migrationSQSPartitionedSuffix},
		{family: MigrationFamilySQSPartitionedMessageDedup, prefix: migrationSQSMsgDedupPrefix + migrationSQSPartitionedSuffix},
		{family: MigrationFamilySQSPartitionedMessageGroup, prefix: migrationSQSMsgGroupPrefix + migrationSQSPartitionedSuffix},
		{family: MigrationFamilySQSPartitionedMessageByAge, prefix: migrationSQSMsgByAgePrefix + migrationSQSPartitionedSuffix},
		{family: MigrationFamilyS3BucketMeta, prefix: s3keys.BucketMetaPrefix},
		{family: MigrationFamilyS3BucketGeneration, prefix: s3keys.BucketGenerationPrefix},
		{family: MigrationFamilyS3BucketCleanup, prefix: s3keys.BucketCleanupPrefix},
		{family: MigrationFamilyS3ObjectManifest, prefix: s3keys.ObjectManifestPrefix},
		{family: MigrationFamilyS3UploadMeta, prefix: s3keys.UploadMetaPrefix},
		{family: MigrationFamilyS3UploadPart, prefix: s3keys.UploadPartPrefix},
		{family: MigrationFamilyS3Blob, prefix: s3keys.BlobPrefix},
		{family: MigrationFamilyS3ChunkRef, prefix: s3keys.ChunkRefPrefix},
		{family: MigrationFamilyS3GCUpload, prefix: s3keys.GCUploadPrefix},
		// File chunk payloads live under !fs|chk| but route through a virtual
		// !fs|route|chk| key via fskeys.ExtractRouteKey. "!fs|chk|" sorts below
		// "!fs|route|chk|", so the user bracket's raw interval never reaches
		// them and, without this bracket, a cross-group split completed and
		// promoted while every chunk of the moved files stayed behind. The
		// default route-key check in migrationBracketRouteCheck applies the
		// logical route filter to the raw scan.
		{family: MigrationFamilyFilesystemChunk, prefix: string(fskeys.ChunkAllPrefix())},
		// Per-route usage counters are stored at !fs|usage|route|<encoded route>
		// and normalize back to the embedded logical route key, so like chunks
		// their raw key sits outside the user bracket's interval. Without this
		// bracket the counter stayed on the source: after cutover the usage scan
		// filtered that copy out because its logical owner had become the
		// target, while target-side updates began from zero, so StatFS
		// undercounted existing files and bytes.
		{family: MigrationFamilyFilesystemUsage, prefix: string(fskeys.UsageRouteAllPrefix())},
	}

	out := make([]MigrationBracket, 0, len(defs))
	for _, def := range defs {
		start := []byte(def.prefix)
		requiresRouteKeyCheck, requiresDecodedS3 := migrationBracketRouteCheck(def.family)
		out = append(out, MigrationBracket{
			BracketID:             uint64(def.family),
			Family:                def.family,
			Start:                 CloneBytes(start),
			End:                   prefixScanEnd(start),
			ExcludePrefixes:       stringsToByteSlices(def.excludePrefixes),
			DrainOnly:             def.drainOnly,
			RequiresRouteKeyCheck: requiresRouteKeyCheck,
			RequiresDecodedS3:     requiresDecodedS3,
		})
	}
	return out
}

func migrationBracketRouteCheck(family uint32) (requiresRouteKeyCheck bool, requiresDecodedS3 bool) {
	switch family {
	case MigrationFamilyS3BucketMeta, MigrationFamilyS3BucketGeneration, MigrationFamilyS3BucketCleanup:
		return false, true
	default:
		return true, false
	}
}

func normalizeMigrationRouteEnd(routeEnd []byte) []byte {
	if len(routeEnd) == 0 {
		return nil
	}
	return routeEnd
}

func stringsToByteSlices(in []string) [][]byte {
	if len(in) == 0 {
		return nil
	}
	out := make([][]byte, len(in))
	for i := range in {
		out[i] = []byte(in[i])
	}
	return out
}

func migrationWallMillisToUint64(ms int64) uint64 {
	if ms <= 0 {
		return 0
	}
	return uint64(ms)
}

func validateSplitJobSource(job SplitJob, source RouteDescriptor) error {
	if job.SourceRouteID != source.RouteID {
		return errors.WithStack(ErrMigrationSourceRouteChanged)
	}
	if len(job.SplitKey) == 0 {
		return errors.WithStack(ErrMigrationInvalidRoute)
	}
	if bytes.Compare(job.SplitKey, source.Start) <= 0 {
		return errors.WithStack(ErrMigrationInvalidRoute)
	}
	if len(source.End) > 0 && bytes.Compare(job.SplitKey, source.End) >= 0 {
		return errors.WithStack(ErrMigrationInvalidRoute)
	}
	return nil
}

func rangesIntersect(aStart, aEnd, bStart, bEnd []byte) bool {
	if len(aEnd) > 0 && bytes.Compare(aEnd, bStart) <= 0 {
		return false
	}
	if len(bEnd) > 0 && bytes.Compare(bEnd, aStart) <= 0 {
		return false
	}
	return true
}

func hasAnyPrefix(key []byte, prefixes [][]byte) bool {
	for _, prefix := range prefixes {
		if bytes.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

func hasAnyExactKey(key []byte, keys [][]byte) bool {
	for _, exact := range keys {
		if bytes.Equal(key, exact) {
			return true
		}
	}
	return false
}

func cloneByteSlices(in [][]byte) [][]byte {
	out := make([][]byte, len(in))
	for i := range in {
		out[i] = CloneBytes(in[i])
	}
	return out
}
