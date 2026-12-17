package store

import (
	"encoding/binary"
	"io"
	"sort"
	"strings"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

func writeRaftControlSnapshot(w io.Writer, records map[string][]byte, index uint64) error {
	if len(records) > maxSnapshotVersionCount {
		return errors.WithStack(ErrSnapshotVersionCountTooLarge)
	}
	if err := binary.Write(w, binary.LittleEndian, index); err != nil {
		return errors.WithStack(err)
	}
	if err := binary.Write(w, binary.LittleEndian, uint64(len(records))); err != nil {
		return errors.WithStack(err)
	}
	keys := make([]string, 0, len(records))
	for key := range records {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if _, err := raftControlKey([]byte(key)); err != nil {
			return err
		}
		if err := writeMVCCSnapshotBytes(w, []byte(key)); err != nil {
			return err
		}
		if err := writeMVCCSnapshotBytes(w, records[key]); err != nil {
			return err
		}
	}
	return nil
}

func readRaftControlSnapshot(r io.Reader, version uint32) (map[string][]byte, uint64, error) {
	records := make(map[string][]byte)
	if version < mvccSnapshotVersionV8 {
		return records, 0, nil
	}
	var index, count uint64
	if err := binary.Read(r, binary.LittleEndian, &index); err != nil {
		return nil, 0, errors.WithStack(err)
	}
	if err := binary.Read(r, binary.LittleEndian, &count); err != nil {
		return nil, 0, errors.WithStack(err)
	}
	if count > maxSnapshotVersionCount {
		return nil, 0, errors.WithStack(ErrSnapshotVersionCountTooLarge)
	}
	previous := ""
	for range count {
		key, err := readRaftControlSnapshotField(r, maxSnapshotKeySize-len(RaftControlMetadataPrefix))
		if err != nil {
			return nil, 0, err
		}
		// previous starts empty, so this also rejects an empty first key.
		if !canonicalCommonControlKey(version, string(key), previous) {
			return nil, 0, errors.New("store: noncanonical raft control snapshot keys")
		}
		value, err := readRaftControlSnapshotField(r, maxSnapshotValueSize)
		if err != nil {
			return nil, 0, err
		}
		previous = string(key)
		records[previous] = value
	}
	return finishControlSnapshot(r, version, records, index)
}

func finishControlSnapshot(r io.Reader, version uint32, records map[string][]byte, index uint64) (map[string][]byte, uint64, error) {
	if err := verifySnapshotControlFloor(records, index); err != nil {
		return nil, 0, err
	}
	if err := readV4ControlSection(r, version, records, index); err != nil {
		return nil, 0, err
	}
	return records, index, nil
}

func canonicalCommonControlKey(version uint32, key, previous string) bool {
	return key > previous && (version < mvccSnapshotVersionV11 ||
		(!dedicatedV4ControlKey(key) && !strings.HasPrefix(key, v4DataPrefix)))
}

func snapshotRouteRecord(records map[string][]byte) (RouteActivationRecord, error) {
	value, present := records[migrationMarker]
	if !present || (len(value) == 1 && value[0] > 0 && value[0] < RouteScopedVersion) {
		return RouteActivationRecord{}, nil
	}
	r, err := DecodeRouteActivationRecord(value)
	return r, errors.Wrap(err, "unsupported migration version identity reader/apply floor")
}

func verifyMemoryRouteRestore(current, candidate map[string][]byte) error {
	old, err := snapshotRouteRecord(current)
	if err != nil {
		return err
	}
	next, err := snapshotRouteRecord(candidate)
	if err != nil || (old.Entry.Index != 0 && old != next) {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	if raw, present := current[string(mvccActivationKey)]; present && next.Entry.Index != 0 {
		logical, err := decodeMVCCActivation(raw)
		if err != nil || logical != next.Logical {
			return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
		}
	}
	return nil
}

// Policies sort before the marker. Validate the complete cut, never a prefix.
func verifySnapshotControlFloor(records map[string][]byte, index uint64) error {
	if hasV4Data(records) {
		return errV4Stream
	}
	r, err := snapshotRouteRecord(records)
	if err != nil {
		return err
	}
	found := false
	for key, value := range records {
		if !strings.HasPrefix(key, "P/") || len(key) != len("P/")+len(raftbootstrap.UUID{})+8 {
			continue
		}
		matched, err := verifyRoutePolicyRow([]byte(key), value, r, index)
		if err != nil {
			return err
		}
		found = found || matched
	}
	if r.Entry.Index == 0 {
		return nil
	}
	if !found {
		return errors.WithStack(ErrMigrationDrainEvidenceUnavailable)
	}
	return verifyStreamRouteRecord(records, r, index)
}

func verifyStreamRouteRecord(records map[string][]byte, r RouteActivationRecord, index uint64) error {
	epoch, err := decodeVersionAdoptionEpoch(records[versionAdoptionMetadataKey])
	if err != nil || epoch == 0 {
		return errors.Join(ErrMigrationDrainEvidenceUnavailable, err)
	}
	logical, err := decodeMVCCActivation(records[string(mvccActivationKey)])
	if err != nil {
		return err
	}
	inventory, err := decodeMigrationDrainInventory(records[migrationDrainInventoryKey])
	if err != nil {
		return err
	}
	return r.VerifyCut(logical, inventory, index)
}

func readRaftControlSnapshotField(r io.Reader, limit int) ([]byte, error) {
	if limit < 0 {
		return nil, errors.New("store: negative raft control snapshot field limit")
	}
	var size uint64
	if err := binary.Read(r, binary.LittleEndian, &size); err != nil {
		return nil, errors.WithStack(err)
	}
	if size > uint64(limit) {
		return nil, errors.New("store: raft control snapshot field exceeds limit")
	}
	value := make([]byte, int(size))
	_, err := io.ReadFull(r, value)
	return value, errors.WithStack(err)
}

func (s *mvccStore) writeSnapshotControlTail(w io.Writer, version uint32) error {
	if version >= mvccSnapshotVersionV7 {
		data, err := encodeMigrationOwnershipPartitions(s.migrationPartitions)
		if err != nil {
			return err
		}
		if err := writeMVCCSnapshotBytes(w, data); err != nil {
			return err
		}
	}
	if version == mvccSnapshotVersionV11 {
		return writeV4ControlSections(w, s.raftControl, s.controlAppliedIndex)
	}
	if version == mvccSnapshotVersionV10 {
		return writeV4DataSnapshot(w, s.raftControl, s.controlAppliedIndex)
	}
	if version >= mvccSnapshotVersionV8 {
		return writeRaftControlSnapshot(w, s.raftControl, s.controlAppliedIndex)
	}
	return nil
}

func stageSnapshotRaftControl(batch *pebble.Batch, records map[string][]byte, index uint64) error {
	for key, value := range records {
		physical, err := raftControlKey([]byte(key))
		if err != nil {
			return err
		}
		if err := batch.Set(physical, encodeValue(value, false, 0, encStateCleartext), nil); err != nil {
			return errors.WithStack(err)
		}
	}
	if index != 0 {
		return setPebbleUint64InBatch(batch, metaAppliedIndexBytes, index)
	}
	return nil
}
