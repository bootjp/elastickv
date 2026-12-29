package backup

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/memcomparable"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func v2SnapshotFixture(t *testing.T, lastCommitTS uint64, rows ...encodedKV) []byte {
	t.Helper()
	var body bytes.Buffer
	mustBinaryWrite(t, &body, lastCommitTS)
	for _, row := range rows {
		mustBinaryWrite(t, &body, uint64(len(row.key)))
		body.Write(row.key)
		mustBinaryWrite(t, &body, uint64(len(row.val)))
		body.Write(row.val)
	}
	mustBinaryWrite(t, &body, uint64(0))
	digest := sha256.Sum256(body.Bytes())
	stream := append([]byte(PebbleSnapshotV2Magic), body.Bytes()...)
	return append(stream, digest[:]...)
}

func v2MetadataRow(name string, value []byte) encodedKV {
	return encodedKV{key: append([]byte{0}, name...), val: value}
}

func v2VersionRow(userKey string, commitTS uint64, value []byte) encodedKV {
	key := memcomparable.AppendSegment([]byte{1}, []byte(userKey))
	return encodedKV{
		key: binary.BigEndian.AppendUint64(key, ^commitTS),
		val: append(make([]byte, snapshotValueHeaderSize), value...),
	}
}

func TestReadSnapshotV2WithFramingAndChecksum(t *testing.T) {
	t.Parallel()
	stream := v2SnapshotFixture(t, 7,
		v2MetadataRow("_meta_last_commit_ts", binary.LittleEndian.AppendUint64(nil, 7)),
		v2VersionRow("a\x00b", 7, []byte("value")),
	)
	for _, tc := range []struct {
		name  string
		input []byte
	}{
		{"raw", stream},
		{"fsm", withFooter(append(fsmHeaderV2(1234, 3, 0), stream...))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var got []SnapshotEntry
			header, framing, err := ReadSnapshotFile(bytes.NewReader(tc.input), func(_ SnapshotHeader, entry SnapshotEntry) error {
				entry.UserKey = bytes.Clone(entry.UserKey)
				entry.UserValue = bytes.Clone(entry.UserValue)
				got = append(got, entry)
				return nil
			})
			if err != nil || header.LastCommitTS != 7 || framing.StoreFormat != PebbleSnapshotV2Magic ||
				len(got) != 1 || string(got[0].UserKey) != "a\x00b" || string(got[0].UserValue) != "value" || got[0].CommitTS != 7 {
				t.Fatalf("header=%+v framing=%+v rows=%+v err=%v", header, framing, got, err)
			}
		})
	}
	assertV2SnapshotChecksumFailures(t, stream)
}

func assertV2SnapshotChecksumFailures(t *testing.T, stream []byte) {
	t.Helper()
	corrupt := bytes.Clone(stream)
	corrupt[len(corrupt)-1] ^= 1
	_, err := ReadSnapshotWithHeader(bytes.NewReader(corrupt), func(SnapshotHeader, SnapshotEntry) error { return nil })
	if !errors.Is(err, ErrSnapshotV2Checksum) {
		t.Fatalf("checksum error = %v", err)
	}
	_, err = ReadSnapshotWithHeader(bytes.NewReader(stream[:len(stream)-32]), func(SnapshotHeader, SnapshotEntry) error { return nil })
	if !errors.Is(err, ErrSnapshotTruncated) {
		t.Fatalf("truncated checksum error = %v", err)
	}
}

func TestV2PrefixKeysFlowThroughLogicalBackup(t *testing.T) {
	t.Parallel()
	// The inverted timestamp of "a" must not sort it after "ab".
	// Include real transaction history so the audit has records to count.
	rollback := string(binary.BigEndian.AppendUint64([]byte("!txn|rb|primary"), 1))
	stream := v2SnapshotFixture(t, 7,
		v2VersionRow(RedisStringPrefix+"a", 7, encodeNewStringValue(t, []byte("new"), 0)),
		v2VersionRow(RedisStringPrefix+"a", 1, encodeNewStringValue(t, []byte("old"), 0)),
		v2VersionRow(RedisStringPrefix+"ab", 2, encodeNewStringValue(t, []byte("neighbour"), 0)),
		v2VersionRow(rollback, 6, []byte{1}),
		// The older unrecognized body must contribute only to supersession.
		v2VersionRow(rollback, 3, []byte{2, 0}),
	)
	root := t.TempDir()
	decoded, err := DecodeSnapshot(bytes.NewReader(stream), DecodeOptions{
		OutRoot: root, Adapters: AdapterSet{Redis: true},
	})
	require.NoError(t, err)
	require.Equal(t, DecodeCounters{Total: 5, Superseded: 2, Redis: 2, Internal: 1}, decoded.Counters)
	dir := filepath.Join(root, "redis", "db_0", "strings")
	require.Equal(t, []byte("new"), readBlob(t, filepath.Join(dir, "a.bin")))
	require.Equal(t, []byte("neighbour"), readBlob(t, filepath.Join(dir, "ab.bin")))

	report, err := AuditInternalRecordGC(bytes.NewReader(stream))
	require.NoError(t, err)
	require.Equal(t, uint64(7), report.LastCommitTS)
	for _, kind := range report.Kinds {
		if kind.Kind == "rollback" {
			require.Equal(t, uint64(1), kind.ObservedRecords)
			require.Equal(t, uint64(1), kind.SupersededVersions)
			require.Zero(t, kind.LatestTombstones)
			require.Equal(t, []InternalRecordGCRetain{
				{Reason: "transaction_retirement_unproven", Records: 1, LogicalBytes: uint64(len(rollback) + 1)},
				{Reason: "unrecognized_record_format"},
			}, kind.Retained)
			return
		}
	}
	t.Fatal("missing rollback audit")
}

func TestV2SnapshotControlMetadata(t *testing.T) {
	t.Parallel()
	const marker = "!txn|meta|raft-control|mvcc-format/rebased-logical-rules"
	canonical := append(make([]byte, snapshotValueHeaderSize), 1)
	tombstone := bytes.Clone(canonical)
	tombstone[0] = 1
	encrypted := bytes.Clone(canonical)
	encrypted[0] = 0x02
	reserved := bytes.Clone(canonical)
	reserved[0] = 0x80
	expiring := bytes.Clone(canonical)
	binary.LittleEndian.PutUint64(expiring[1:snapshotValueHeaderSize], 42)
	// An unknown tag-zero name can resemble an ordinary versioned key.
	versionSuffix := string(binary.BigEndian.AppendUint64(nil, ^uint64(7)))
	for _, tc := range []struct {
		name    string
		key     string
		value   []byte
		wantErr error
	}{
		{name: "rebased", key: marker, value: canonical},
		{name: "case variant", key: marker[:len(marker)-1] + "S", value: canonical, wantErr: ErrSnapshotProtectedControlMetadata},
		{name: "extended key", key: marker + "x", value: canonical, wantErr: ErrSnapshotProtectedControlMetadata},
		{name: "short key", key: marker[:len(marker)-1], value: canonical, wantErr: ErrSnapshotProtectedControlMetadata},
		{name: "extended value", key: marker, value: append(bytes.Clone(canonical), 0), wantErr: ErrSnapshotProtectedControlMetadata},
		{name: "short value", key: marker, value: canonical[:len(canonical)-1], wantErr: ErrSnapshotProtectedControlMetadata},
		{name: "deleted marker", key: marker, value: tombstone, wantErr: ErrSnapshotProtectedControlMetadata},
		{name: "encrypted marker", key: marker, value: encrypted, wantErr: ErrSnapshotProtectedControlMetadata},
		{name: "reserved flag", key: marker, value: reserved, wantErr: ErrSnapshotProtectedControlMetadata},
		{name: "expiring marker", key: marker, value: expiring, wantErr: ErrSnapshotProtectedControlMetadata},
		{name: "unknown metadata", key: "x" + versionSuffix, value: canonical, wantErr: ErrSnapshotV2Key},
		{name: "control prefix case", key: "!txn|meta|raft-controL|P" + versionSuffix, value: canonical, wantErr: ErrSnapshotV2Key},
		{name: "missing delimiter", key: "!txn|meta|raft-control" + versionSuffix, value: canonical, wantErr: ErrSnapshotV2Key},
		{name: "sibling namespace", key: "!txn|meta|raft-controlX|P" + versionSuffix, value: canonical, wantErr: ErrSnapshotV2Key},
		{name: "former marker", key: "_meta_mvcc_rebased_logical_rules", value: canonical, wantErr: ErrSnapshotV2Key},
		{name: "malformed", key: marker, value: append(make([]byte, snapshotValueHeaderSize), 2), wantErr: ErrSnapshotProtectedControlMetadata},
		{name: "protected", key: "!txn|meta|raft-control|P", value: canonical, wantErr: ErrSnapshotProtectedControlMetadata},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			stream := v2SnapshotFixture(t, 7, v2MetadataRow(tc.key, tc.value), v2VersionRow("a", 7, []byte("value")))
			var keys []string
			_, _, err := ReadSnapshotFile(bytes.NewReader(stream), func(_ SnapshotHeader, entry SnapshotEntry) error {
				keys = append(keys, string(entry.UserKey))
				return nil
			})
			require.ErrorIs(t, err, tc.wantErr)
			if tc.wantErr != nil {
				require.Empty(t, keys)
				return
			}
			require.Equal(t, []string{"a"}, keys)
		})
	}
}
