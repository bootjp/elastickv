package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"sort"
	"strings"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// Keep the reserved Raft prefix for access control, encryption and native SST
// snapshots. Only the stream format separates bulk rows from control records.
const v4DataPrefix = "migration-v4-data/"

func v4BulkKey(key []byte) bool {
	const job = "migration-v4/"
	const directory = "migration-v4-index/"
	switch {
	case len(key) == len(job)+25 && bytes.HasPrefix(key, []byte(job)):
		return key[len(job)+16] == 'p'
	case len(key) == len(directory)+sha256.Size+8:
		return bytes.HasPrefix(key, []byte(directory))
	}
	return false
}

func v4DataKey(key []byte) []byte {
	return append([]byte(v4DataPrefix), key...)
}

func (b *v4ControlBudget) bulkKey(key []byte, size int, dedicated bool) []byte {
	if dedicated {
		return v4DataKey(key)
	}
	b.add(len(key), size)
	return key
}

// Layout is immutable after page one. The shared ledger can become certified
// later, and old certified streams still use the original page keys.
func (s *v4Staging) dedicatedData(ctx context.Context, st RaftControlMetadataReader) (bool, error) {
	raw, err := st.ReadRaftControlMetadata(ctx, s.key('d', 0))
	if errors.Is(err, ErrKeyNotFound) {
		return false, nil
	}
	if err != nil || len(raw) != v4LayoutBytes || !bytes.Equal(raw[:sha256.Size], s.headerDigest[:]) {
		return false, errors.Join(errV4Stream, err)
	}
	return true, nil
}

func (s *v4Staging) readBulk(ctx context.Context, st RaftControlMetadataStore, key []byte) ([]byte, error) {
	dedicated, err := s.dedicatedData(ctx, st)
	if err != nil {
		return nil, err
	}
	if dedicated {
		key = v4DataKey(key)
	}
	return readV4Metadata(ctx, st, key)
}

func (s *v4Staging) appendLayout(ctx context.Context, st RaftControlMetadataStore, b *v4ControlBudget, seq uint64) (bool, error) {
	dedicated, err := s.dedicatedData(ctx, st)
	if err != nil || (dedicated && (!b.certified || seq == 1)) {
		return false, errors.Join(errV4Stream, err)
	}
	if seq == 1 && b.certified {
		raw, err := st.ReadRaftControlMetadata(ctx, []byte(migrationMarker))
		if err != nil {
			return false, errors.WithStack(err)
		}
		r, err := DecodeRouteActivationRecord(raw)
		if err != nil || !r.DedicatedData {
			return false, err
		}
		b.add(len(s.key('d', 0)), v4LayoutBytes)
		return true, nil
	}
	return dedicated, nil
}

func (s *v4Staging) stagePageLedger(ctx context.Context, st RaftControlMetadataStore, b v4ControlBudget, dedicated bool, seq uint64, digest [sha256.Size]byte, indexed bool) error {
	if err := b.stage(ctx, st); err != nil {
		return err
	}
	if !dedicated {
		return nil
	}
	key := s.key('d', 0)
	var root [sha256.Size]byte
	if seq == 1 {
		var err error
		root, err = v4DataSeed(func(key []byte) ([]byte, error) { return readV4Metadata(ctx, st, key) }, s.job, s.headerDigest)
		if err != nil {
			return err
		}
	} else {
		prev, err := readV4Metadata(ctx, st, key)
		if err != nil || len(prev) != v4LayoutBytes {
			return errors.Join(errV4Stream, err)
		}
		root = [sha256.Size]byte(prev[sha256.Size:])
	}
	root = v4PageChain(root, digest, indexed)
	return stageV4Metadata(ctx, st, key, append(bytes.Clone(s.headerDigest[:]), root[:]...))
}

func v4DataSnapshotReady(records map[string][]byte) error {
	b := newV4ControlBudget()
	_, err := b.loadLedger(records[v4ControlBudgetKey], false)
	if err != nil || !b.certified {
		return ErrInvalidExportBudget
	}
	r, err := snapshotRouteRecord(records)
	if err != nil || !r.DedicatedData {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	return nil
}

func validV4DataRecord(key string, value []byte) bool {
	logical, ok := strings.CutPrefix(key, v4DataPrefix)
	if !ok || !v4BulkKey([]byte(logical)) || binary.BigEndian.Uint64([]byte(logical[len(logical)-8:])) == 0 {
		return false
	}
	if strings.HasPrefix(logical, "migration-v4-index/") {
		return len(value) == 8 && binary.BigEndian.Uint64(value) != 0
	}
	if len(value) <= sha256.Size || len(value) > maxSnapshotValueSize {
		return false
	}
	digest := sha256.Sum256(value[sha256.Size:])
	return bytes.Equal(digest[:], value[:sha256.Size])
}

func hasV4Data(records map[string][]byte) bool {
	for k := range records {
		if strings.HasPrefix(k, v4DataPrefix) {
			return true
		}
	}
	return false
}

func writeV4DataSnapshot(w io.Writer, records map[string][]byte, index uint64) error {
	if err := v4DataSnapshotReady(records); err != nil {
		return err
	}
	control := make(map[string][]byte)
	var keys []string
	for k, v := range records {
		if strings.HasPrefix(k, v4DataPrefix) {
			if !validV4DataRecord(k, v) {
				return errV4Stream
			}
			keys = append(keys, k)
		} else {
			control[k] = v
		}
	}
	if err := writeRaftControlSnapshot(w, control, index); err != nil {
		return err
	}
	return writeV4BulkRows(w, records, keys)
}

func writeV4BulkRows(w io.Writer, records map[string][]byte, keys []string) error {
	sort.Strings(keys)
	if err := binary.Write(w, binary.LittleEndian, uint64(len(keys))); err != nil {
		return errors.WithStack(err)
	}
	for _, k := range keys {
		if err := writeMVCCSnapshotBytes(w, []byte(k)); err != nil {
			return err
		}
		if err := writeMVCCSnapshotBytes(w, records[k]); err != nil {
			return err
		}
	}
	return nil
}

// The count is never used to preallocate. Consume one bounded record at a
// time into the unpublished candidate, covered by the outer snapshot CRC.
func readV4DataSnapshot(r io.Reader, version uint32, records map[string][]byte, put func([]byte, []byte) error) error {
	if version < mvccSnapshotVersionV10 {
		return nil
	}
	var count uint64
	if err := binary.Read(r, binary.LittleEndian, &count); err != nil {
		return errors.WithStack(err)
	}
	if count == 0 && version == mvccSnapshotVersionV11 {
		return nil // An activated group may not have received its first page.
	}
	if count == 0 {
		return errV4Stream
	}
	if err := v4DataSnapshotReady(records); err != nil {
		return err
	}
	return readV4DataRows(r, count, put)
}

func readV4DataRows(r io.Reader, count uint64, put func([]byte, []byte) error) error {
	const maxKey = len(v4DataPrefix) + len("migration-v4-index/") + sha256.Size + v4SequenceBytes
	var previous string
	for range count {
		key, err := readRaftControlSnapshotField(r, maxKey)
		if err != nil {
			return err
		}
		if string(key) <= previous {
			return errV4Stream
		}
		value, err := readRaftControlSnapshotField(r, maxSnapshotValueSize)
		if err != nil {
			return err
		}
		if !validV4DataRecord(string(key), value) {
			return errV4Stream
		}
		if err := put(key, value); err != nil {
			return err
		}
		previous = string(key)
	}
	return nil
}

func (s *pebbleStore) restoreV4DataDB(r io.Reader, db *pebble.DB, meta streamingMVCCRestoreMetadata) error {
	if meta.snapshotVersion < mvccSnapshotVersionV10 {
		return nil
	}
	// Restore owns dbMu, not applyMu. Do not borrow the live entry's pin
	// or acquire applyMu in reverse order. Release before snapshot exchange.
	var pin pebbleApplyMutex
	pin.Lock()
	defer pin.Unlock()
	if err := pin.pinStorage(s.snapshotWriteCache); err != nil {
		return err
	}
	return readV4DataSnapshot(r, meta.snapshotVersion, meta.raftControl, func(key, value []byte) error {
		physical, err := raftControlKey(key)
		if err != nil {
			return err
		}
		body, state, err := s.sealValueForKey(physical, value, 0, false, false, 0)
		if err != nil {
			return err
		}
		if state == encStateCleartext {
			body = encodeValue(body, false, 0, state)
		}
		return errors.WithStack(db.Set(physical, body, pebble.NoSync))
	})
}
