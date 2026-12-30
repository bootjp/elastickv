package store

import (
	"bytes"
	"slices"
	"strings"

	"github.com/cockroachdb/errors"
)

var inventoryV4Namespaces = [...]string{v4BracketPrefix, v4PageIndexPrefix, v4JobAllowancePrefix, v4JobBudgetPrefix}

type inventorySnapshotCapacityRow struct {
	key   string
	value []byte
}

// Only V4 capacity rows are retained. The native limits bound the amount
// retained even when the snapshot's own ledger is malformed. Snapshot scan
// order gives each namespace the same order as a native Pebble range scan.
type inventorySnapshotV4Capacity struct {
	overflowed                      bool
	rows                            map[string][]inventorySnapshotCapacityRow
	ledger                          *v4ControlBudget
	buffer                          v4ControlBudget
	orphan                          bool
	generationUsed, generationLimit GenerationCapacity
}

func (c *inventorySnapshotV4Capacity) visit(key, metadataKey, value []byte) error {
	name, ok := bytes.CutPrefix(metadataKey, []byte(RaftControlMetadataPrefix))
	if !ok {
		return nil
	}
	switch {
	case bytes.Equal(name, []byte(v4IsolatedBudgetKey)):
		return c.readLedger(key, value)
	case bytes.Equal(name, []byte(generationPrefix+"usage")):
		return c.readGenerationLimit(key, value)
	case bytes.HasPrefix(name, []byte(generationPrefix+"r")):
		return c.readGenerationReservation(key, name[len(generationPrefix)+1:], value)
	}
	if !c.orphan {
		c.orphan = inventoryV4Orphan(name)
	}
	for _, prefix := range inventoryV4Namespaces {
		if bytes.HasPrefix(name, []byte(prefix)) {
			return c.add(prefix, key, name, value)
		}
	}
	return nil
}

func (c *inventorySnapshotV4Capacity) readGenerationLimit(key, value []byte) error {
	var decoder pebbleStore
	body, err := decoder.decodeRaftControlValue(key, value)
	if err != nil {
		return err
	}
	c.generationLimit, err = decodeCapacity(body)
	return err
}

func (c *inventorySnapshotV4Capacity) readGenerationReservation(key, reservation, value []byte) error {
	var decoder pebbleStore
	body, err := decoder.decodeRaftControlValue(key, value)
	if err != nil {
		return err
	}
	return c.generationUsed.addV4GenerationReservation(reservation, body)
}

func inventoryV4Orphan(key []byte) bool {
	if bytes.HasPrefix(key, []byte(v4JobBudgetPrefix)) {
		return true
	}
	for _, prefix := range v4OrphanCapacityPrefixes {
		if bytes.HasPrefix(key, []byte(prefix)) {
			return true
		}
	}
	return false
}

func (c *inventorySnapshotV4Capacity) readLedger(key, value []byte) error {
	var decoder pebbleStore
	body, err := decoder.decodeRaftControlValue(key, value)
	if err != nil {
		return err
	}
	ledger := newV4ControlBudget()
	ledger.isolated = true
	if err := ledger.loadIsolatedLedger(body); err != nil {
		return err
	}
	c.ledger = &ledger
	return nil
}

func (c *inventorySnapshotV4Capacity) add(prefix string, key, name, value []byte) error {
	if c.rows == nil {
		c.rows = make(map[string][]inventorySnapshotCapacityRow)
		c.buffer = newV4ControlBudget()
	}
	if c.overflowed {
		return nil
	}
	var decoder pebbleStore
	body, err := decoder.decodeRaftControlValue(key, value)
	if err != nil {
		return err
	}
	c.buffer.add(len(name), len(body))
	c.overflowed = c.buffer.err() != nil
	if !c.overflowed {
		c.rows[prefix] = append(c.rows[prefix], inventorySnapshotCapacityRow{key: string(name), value: body})
	}
	return nil
}

func (c *inventorySnapshotV4Capacity) verify(encrypted bool) error {
	if encrypted {
		return nil
	}
	if c.generationUsed != c.generationLimit {
		return ErrInvalidExportBudget
	}
	if c.ledger == nil {
		if c.orphan {
			return errV4StoredCapacity
		}
		return nil
	}
	if c.overflowed {
		return errors.Join(errV4StoredCapacity, ErrInvalidExportBudget)
	}
	if err := verifyV4ControlCapacityRecords(*c.ledger, c.scan, c.read); err != nil {
		return errors.Join(errV4StoredCapacity, err)
	}
	return nil
}

func (c *inventorySnapshotV4Capacity) scan(prefix string, budget *v4ControlBudget, visit func([]byte, []byte) error) error {
	for _, row := range c.rows[prefix] {
		budget.add(len(row.key), len(row.value))
		if visit != nil {
			if err := visit([]byte(row.key[len(prefix):]), row.value); err != nil {
				return err
			}
		}
		if err := budget.err(); err != nil {
			return err
		}
	}
	return nil
}

func (c *inventorySnapshotV4Capacity) read(key []byte) ([]byte, error) {
	for _, prefix := range inventoryV4Namespaces {
		if bytes.HasPrefix(key, []byte(prefix)) {
			rows := c.rows[prefix]
			i, ok := slices.BinarySearchFunc(rows, string(key), func(row inventorySnapshotCapacityRow, key string) int {
				return strings.Compare(row.key, key)
			})
			if ok {
				return rows[i].value, nil
			}
			break
		}
	}
	return nil, ErrKeyNotFound
}
