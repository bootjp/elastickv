package etcd

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

// QuorumWriteRoster pins an authenticated WAL generation for each voter in
// each enabled Raft group. It is immutable once loaded.
type QuorumWriteRoster struct {
	groups map[uint64]map[uint64]mvccWALRecoveryBinding
}

const maxQuorumWriteRosterSize = 64 << 10

// LoadQuorumWriteRoster returns nil for an unset path.
func LoadQuorumWriteRoster(path string) (*QuorumWriteRoster, error) {
	if path == "" {
		return nil, nil
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open quorum write roster: %w", err)
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxQuorumWriteRosterSize+1))
	if err != nil {
		return nil, fmt.Errorf("read quorum write roster: %w", err)
	}
	if len(data) > maxQuorumWriteRosterSize {
		return nil, fmt.Errorf("quorum write roster exceeds %d bytes", maxQuorumWriteRosterSize)
	}
	return parseQuorumWriteRoster(data)
}

func parseQuorumWriteRoster(data []byte) (*QuorumWriteRoster, error) {
	var source map[uint64]struct {
		Lineage string            `json:"lineage"`
		Voters  map[uint64]string `json:"voters"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&source); err != nil {
		return nil, fmt.Errorf("decode quorum write roster: %w", err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return nil, errors.New("unexpected data after quorum write roster")
	}
	if len(source) == 0 {
		return nil, errors.New("quorum write roster must contain at least one group")
	}
	roster := &QuorumWriteRoster{groups: make(map[uint64]map[uint64]mvccWALRecoveryBinding, len(source))}
	for group, entry := range source {
		lineage, ok := decodeQuorumWritePin(entry.Lineage)
		if !ok || len(entry.Voters) != quorumWriteVoterCount {
			return nil, fmt.Errorf("quorum write group %d requires a lineage and three voters", group)
		}
		voters := make(map[uint64]mvccWALRecoveryBinding, len(entry.Voters))
		for id, pin := range entry.Voters {
			generation, ok := decodeQuorumWritePin(pin)
			if !ok || id == 0 {
				return nil, fmt.Errorf("quorum write group %d has invalid voter %d or WAL generation", group, id)
			}
			voters[id] = mvccWALRecoveryBinding{Group: group, Replica: id, Lineage: lineage, Generation: generation}
		}
		roster.groups[group] = voters
	}
	return roster, nil
}

func decodeQuorumWritePin(pin string) ([16]byte, bool) {
	var value [16]byte
	if len(pin) != hex.EncodedLen(len(value)) {
		return value, false
	}
	_, err := hex.Decode(value[:], []byte(pin))
	return value, err == nil && value != [16]byte{}
}
