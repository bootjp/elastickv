package backup

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/bootjp/elastickv/internal/memcomparable"
	"github.com/cockroachdb/errors"
)

func v2SnapshotFixture(t *testing.T) []byte {
	t.Helper()
	var stream bytes.Buffer
	stream.WriteString(PebbleSnapshotV2Magic)
	var body bytes.Buffer
	mustBinaryWrite(t, &body, uint64(7))
	meta := append([]byte{0}, []byte("_meta_last_commit_ts")...)
	mustBinaryWrite(t, &body, uint64(len(meta)))
	body.Write(meta)
	mustBinaryWrite(t, &body, uint64(8))
	mustBinaryWrite(t, &body, uint64(7))
	key := memcomparable.AppendSegment([]byte{1}, []byte("a\x00b"))
	key = binary.BigEndian.AppendUint64(key, ^uint64(7))
	mustBinaryWrite(t, &body, uint64(len(key)))
	body.Write(key)
	value := append(make([]byte, snapshotValueHeaderSize), []byte("value")...)
	mustBinaryWrite(t, &body, uint64(len(value)))
	body.Write(value)
	mustBinaryWrite(t, &body, uint64(0))
	stream.Write(body.Bytes())
	digest := sha256.Sum256(body.Bytes())
	stream.Write(digest[:])
	return stream.Bytes()
}

func TestReadSnapshotV2WithFramingAndChecksum(t *testing.T) {
	t.Parallel()
	stream := v2SnapshotFixture(t)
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
	var body bytes.Buffer
	mustBinaryWrite(t, &body, uint64(3))
	for _, row := range []struct {
		key string
		ts  uint64
	}{
		{"a", 3}, {"a", 1}, {"ab", 2},
	} {
		key := memcomparable.AppendSegment([]byte{1}, []byte(row.key))
		key = binary.BigEndian.AppendUint64(key, ^row.ts)
		mustBinaryWrite(t, &body, uint64(len(key)))
		body.Write(key)
		value := append(make([]byte, snapshotValueHeaderSize), []byte("v")...)
		mustBinaryWrite(t, &body, uint64(len(value)))
		body.Write(value)
	}
	mustBinaryWrite(t, &body, uint64(0))
	digest := sha256.Sum256(body.Bytes())
	stream := append(append([]byte(PebbleSnapshotV2Magic), body.Bytes()...), digest[:]...)
	_, err := DecodeSnapshot(bytes.NewReader(stream), DecodeOptions{
		OutRoot: t.TempDir(), Adapters: AdapterSet{Redis: true},
	})
	if err != nil {
		t.Fatalf("decode logical v2 prefix keys: %v", err)
	}
	if _, err := AuditInternalRecordGC(bytes.NewReader(stream)); err != nil {
		t.Fatalf("audit v2 prefix keys: %v", err)
	}
}
