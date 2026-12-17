package store

import (
	"context"
	"encoding/binary"
	"io"
	"strings"

	"github.com/cockroachdb/errors"
)

func dedicatedV4ControlEnabled(ctx context.Context, st RaftControlMetadataReader) (bool, error) {
	raw, err := st.ReadRaftControlMetadata(ctx, []byte(migrationMarker))
	if errors.Is(err, ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	route, err := snapshotRouteRecord(map[string][]byte{migrationMarker: raw})
	return route.DedicatedControl, err
}

// V11 keeps the physical control keys unchanged. Only the snapshot stream and
// admission ledger separate V4 control from unrelated replicated metadata.
func dedicatedV4ControlKey(key string) bool {
	return key == v4ControlBudgetKey || strings.HasPrefix(key, v4ParticipantPrefix) ||
		strings.HasPrefix(key, "migration-v4/") || strings.HasPrefix(key, "migration-v4-index/")
}

func validateV4ControlSection(records map[string][]byte) error {
	if len(records) == 0 {
		return nil
	}
	measured, ledger := newV4ControlBudget(), newV4ControlBudget()
	if _, err := ledger.loadLedger(records[v4ControlBudgetKey], false); err != nil || !ledger.certified {
		return ErrInvalidExportBudget
	}
	return measureV4ControlSection(records, measured, ledger)
}

func measureV4ControlSection(records map[string][]byte, measured, ledger v4ControlBudget) error {
	var participant bool
	for k, v := range records {
		if !dedicatedV4ControlKey(k) || v4BulkKey([]byte(k)) {
			return errV4Stream
		}
		if strings.HasPrefix(k, v4ParticipantPrefix) {
			if participant || !isV4ParticipantKey([]byte(k)) {
				return errV4ParticipantEvidence
			}
			participant = true
		}
		measured.add(len(k), len(v))
	}
	if !participant || measured.records < ledger.records || measured.remainingBytes < ledger.remainingBytes {
		return ErrInvalidExportBudget
	}
	return measured.err()
}

func writeV4ControlSections(w io.Writer, records map[string][]byte, index uint64) error {
	route, err := snapshotRouteRecord(records)
	if err != nil || !route.DedicatedControl {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	common, isolated := make(map[string][]byte), make(map[string][]byte)
	bulk, err := splitV4ControlSections(records, common, isolated)
	if err != nil {
		return err
	}
	if err := validateV4ControlSection(isolated); err != nil {
		return err
	}
	if len(bulk) != 0 && len(isolated) == 0 {
		return errV4Stream
	}
	if err := writeRaftControlSnapshot(w, common, index); err != nil {
		return err
	}
	if err := writeRaftControlSnapshot(w, isolated, index); err != nil {
		return err
	}
	return writeV4BulkRows(w, records, bulk)
}

func splitV4ControlSections(records, common, isolated map[string][]byte) ([]string, error) {
	var bulk []string
	for key, value := range records {
		switch {
		case dedicatedV4ControlKey(key):
			isolated[key] = value
		case strings.HasPrefix(key, v4DataPrefix):
			if !validV4DataRecord(key, value) {
				return nil, errV4Stream
			}
			bulk = append(bulk, key)
		default:
			common[key] = value
		}
	}
	return bulk, nil
}

func readV4ControlSection(r io.Reader, version uint32, records map[string][]byte, index uint64) error {
	route, err := snapshotRouteRecord(records)
	if err != nil || route.DedicatedControl != (version == mvccSnapshotVersionV11) {
		return errors.Join(errV4Stream, err)
	}
	if !route.DedicatedControl {
		return nil
	}
	return mergeV4ControlSection(r, records, index)
}

func mergeV4ControlSection(r io.Reader, records map[string][]byte, index uint64) error {
	for key := range records {
		if dedicatedV4ControlKey(key) {
			return errV4Stream
		}
	}
	var header [2]uint64
	if err := binary.Read(r, binary.LittleEndian, &header); err != nil {
		return errors.WithStack(err)
	}
	if header[0] != index || header[1] > maxSnapshotVersionCount {
		return errV4Stream
	}
	isolated, err := readV4ControlRows(r, header[1])
	if err != nil {
		return err
	}
	for key, value := range isolated {
		records[key] = value
	}
	return nil
}

// Check the remaining aggregate allowance before allocating each field.
func readV4ControlRows(r io.Reader, count uint64) (map[string][]byte, error) {
	rows := make(map[string][]byte)
	b := newV4ControlBudget()
	previous := ""
	for range count {
		remaining := int(b.remainingBytes) - v4ControlFieldPairBytes
		key, err := readRaftControlSnapshotField(r, min(remaining, maxSnapshotKeySize-len(RaftControlMetadataPrefix)))
		if err != nil {
			return nil, err
		}
		if string(key) <= previous || !dedicatedV4ControlKey(string(key)) {
			return nil, errV4Stream
		}
		value, err := readRaftControlSnapshotField(r, remaining-len(key))
		if err != nil {
			return nil, err
		}
		b.add(len(key), len(value))
		previous = string(key)
		rows[previous] = value
	}
	return rows, validateV4ControlSection(rows)
}
