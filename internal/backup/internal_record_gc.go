package backup

import (
	"bytes"
	"encoding/binary"
	"io"

	"github.com/bootjp/elastickv/internal/txnrecord"
)

// InternalRecordGCReport describes one immutable snapshot. An offline
// snapshot cannot establish eligibility for cleanup on a live cluster.
type InternalRecordGCReport struct {
	LastCommitTS              uint64                 `json:"last_commit_ts"`
	EligibleRecords           uint64                 `json:"eligible_records"`
	EstimatedReclaimableBytes uint64                 `json:"estimated_reclaimable_bytes"`
	Kinds                     []InternalRecordGCKind `json:"kinds"`
}

type InternalRecordGCKind struct {
	Kind               string                   `json:"kind"`
	ObservedRecords    uint64                   `json:"observed_records"`
	SupersededVersions uint64                   `json:"superseded_versions"`
	LatestTombstones   uint64                   `json:"latest_tombstones"`
	Retained           []InternalRecordGCRetain `json:"retained"`
}

type InternalRecordGCRetain struct {
	Reason       string `json:"reason"`
	Records      uint64 `json:"records"`
	LogicalBytes uint64 `json:"logical_bytes"`
}

// Prefixes and versions mirror kv/txn_keys.go, kv/txn_codec.go and
// adapter/redis_txn.go so the offline reader needs no live-cluster machinery.
var internalRecordGCSpecs = []struct {
	kind     string
	reason   string
	prefixes []string
	valid    func(keySuffix, value []byte) bool
}{
	{"lock", "requires_live_transaction_recovery", []string{"!txn|lock|"}, validGCTransactionLock},
	{"intent", "requires_live_transaction_recovery", []string{"!txn|int|"}, validGCTransactionIntent},
	{"commit", "transaction_retirement_unproven", []string{"!txn|cmt|"}, validGCCommitRecord},
	{"rollback", "transaction_retirement_unproven", []string{"!txn|rb|"}, validGCRollbackRecord},
	{"redis_conflict_fence", "redis_transaction_horizon_unproven", []string{
		"!redis|txn-wide-hash|", "!redis|txn-wide-set|", "!redis|txn-wide-list|", "!redis|txn-wide-zset|",
	}, validGCRedisFence},
}

// AuditInternalRecordGC only returns counts after the entire input passes
// validation. Logical bytes are the decoded key and value lengths.
func AuditInternalRecordGC(r io.Reader) (InternalRecordGCReport, error) {
	kinds := make([]InternalRecordGCKind, len(internalRecordGCSpecs))
	for i, spec := range internalRecordGCSpecs {
		kinds[i] = InternalRecordGCKind{
			Kind: spec.kind,
			Retained: []InternalRecordGCRetain{
				{Reason: spec.reason},
				{Reason: "unrecognized_record_format"},
			},
		}
	}

	var versions latestVersionFilter
	header, _, err := ReadSnapshotFile(r, func(header SnapshotHeader, entry SnapshotEntry) error {
		newest, err := versions.keepWithHeader(header, entry)
		if err != nil {
			return err
		}
		countInternalGCRecord(kinds, entry, newest)
		return nil
	})
	if err != nil {
		return InternalRecordGCReport{}, err
	}
	return InternalRecordGCReport{LastCommitTS: header.LastCommitTS, Kinds: kinds}, nil
}

func countInternalGCRecord(kinds []InternalRecordGCKind, entry SnapshotEntry, newest bool) {
	for i, spec := range internalRecordGCSpecs {
		for _, prefix := range spec.prefixes {
			suffix, ok := bytes.CutPrefix(entry.UserKey, []byte(prefix))
			if !ok {
				continue
			}
			switch {
			case !newest:
				kinds[i].SupersededVersions++
			case entry.Tombstone:
				kinds[i].LatestTombstones++
			default:
				kinds[i].ObservedRecords++
				reason := 0
				if entry.ExpireAt != 0 || !spec.valid(suffix, entry.UserValue) {
					reason = 1
				}
				retained := &kinds[i].Retained[reason]
				retained.Records++
				retained.LogicalBytes += uint64(len(entry.UserKey)) + uint64(len(entry.UserValue))
			}
			return
		}
	}
}

func validGCTransactionLock(_, value []byte) bool {
	const (
		headerBytes  = 26
		primaryFlag  = 1 << 0
		commitTSFlag = 1 << 1
		knownFlags   = primaryFlag | commitTSFlag
	)
	value, _, ok := txnrecord.Split(value)
	if !ok || len(value) < headerBytes || value[17]&^byte(knownFlags) != 0 {
		return false
	}
	primary := value[headerBytes:]
	if value[17]&commitTSFlag != 0 {
		if len(primary) < 8 || binary.BigEndian.Uint64(primary[len(primary)-8:]) <= binary.BigEndian.Uint64(value[1:]) {
			return false
		}
		primary = primary[:len(primary)-8]
	}
	return uint64(len(primary)) == binary.BigEndian.Uint64(value[18:])
}

func validGCTransactionIntent(_, value []byte) bool {
	const headerBytes = 18
	return len(value) >= headerBytes && value[0] == 1 && value[9] <= 1 &&
		uint64(len(value[headerBytes:])) == binary.BigEndian.Uint64(value[10:])
}

func validGCCommitRecord(suffix, value []byte) bool {
	ts, _, ok := txnrecord.Decision(value, true)
	return ok && len(suffix) >= 8 && ts > binary.BigEndian.Uint64(suffix[len(suffix)-8:])
}

func validGCRollbackRecord(suffix, value []byte) bool {
	_, _, ok := txnrecord.Decision(value, false)
	return len(suffix) >= 8 && ok
}

func validGCRedisFence(_, value []byte) bool {
	return len(value) == 0 || bytes.Equal(value, []byte("\x00elastickv:redis-occ-fence:v1"))
}
