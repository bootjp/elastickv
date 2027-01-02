package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// A row area has its own quota. Pebble streams these authenticated keys
// through its native snapshots. Never put them in the in-memory control map.
const generationPrefix = "migration-v4-rows/"
const generationProgressSize = 3 * v4SequenceBytes

type GenerationCapacity struct{ Rows, Bytes uint64 }

func (c GenerationCapacity) encode() []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, c.Rows), c.Bytes)
}

func decodeCapacity(b []byte) (GenerationCapacity, error) {
	if len(b) != 2*v4SequenceBytes {
		return GenerationCapacity{}, errV4Stream
	}
	c := GenerationCapacity{binary.BigEndian.Uint64(b), binary.BigEndian.Uint64(b[v4SequenceBytes:])}
	if c.Rows > maxSnapshotVersionCount || c.Bytes > uint64(max(0, maxSnapshotValueSize)) {
		return GenerationCapacity{}, ErrInvalidExportBudget
	}
	return c, nil
}

func (t *MigrationV4Transfer) generationKey(kind byte) []byte {
	return v4GenerationKey(kind, t.job.headerDigest)
}

func v4GenerationKey(kind byte, header [sha256.Size]byte) []byte {
	return append(append([]byte(generationPrefix), kind), header[:]...)
}

func (t *MigrationV4Transfer) generationScope() error {
	if v4IndexedScope(t.ctx, t.st).pebble == nil {
		return ErrRaftControlScopeRequired
	}
	h, err := readV4Metadata(t.ctx, t.st, t.job.key('h', 0))
	if err != nil || !t.job.matchesHeader(h) {
		return generationReadError(err)
	}
	return nil
}

// CheckGenerationCapacity requires the reservation made at opening.
// A resumed page or seal cannot create a new reservation.
func (t *MigrationV4Transfer) CheckGenerationCapacity(c GenerationCapacity) error {
	if err := t.generationScope(); err != nil {
		return err
	}
	raw, err := readV4Metadata(t.ctx, t.st, t.generationKey('r'))
	if err != nil {
		return generationReadError(err)
	}
	if _, err := decodeCapacity(raw); err != nil {
		return errV4StoredCapacity
	}
	if !bytes.Equal(raw, c.encode()) {
		return ErrMigrationOwnership
	}
	return nil
}

// ReserveGeneration fixes the entire bracket allowance before copying any
// pages. Retries cannot replenish a partially consumed allowance.
func (t *MigrationV4Transfer) ReserveGeneration(c GenerationCapacity) error {
	if err := t.generationScope(); err != nil {
		return err
	}
	key := t.generationKey('r')
	prev, err := readV4Metadata(t.ctx, t.st, key)
	if err == nil {
		if !bytes.Equal(prev, c.encode()) {
			return ErrMigrationOwnership
		}
		return nil
	}
	if !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	if last, _, err := t.job.progress(t.ctx, t.st); err != nil || last != 0 {
		return errors.Join(errV4Stream, err)
	}
	if err := t.chargeGeneration(c); err != nil {
		return err
	}
	if err := stageV4Metadata(t.ctx, t.st, key, c.encode()); err != nil {
		return err
	}
	return stageV4Metadata(t.ctx, t.st, t.generationKey('p'), binary.BigEndian.AppendUint64(c.encode(), 0))
}

func (t *MigrationV4Transfer) chargeGeneration(c GenerationCapacity) error {
	key := []byte(generationPrefix + "usage")
	raw, err := readV4Metadata(t.ctx, t.st, key)
	var used GenerationCapacity
	if err == nil {
		used, err = decodeCapacity(raw)
	}
	if err != nil && !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	if _, err := decodeCapacity(c.encode()); err != nil {
		return err
	}
	charge := generationQuotaCharge(c)
	total := GenerationCapacity{Rows: used.Rows + charge.Rows, Bytes: used.Bytes + charge.Bytes}
	if _, err := decodeCapacity(total.encode()); err != nil {
		return err
	}
	return stageV4Metadata(t.ctx, t.st, key, total.encode())
}

// Restore checks the generation ledger separately from the control ledger.
// An inconsistent reservation must never be used to refund another bracket's
// capacity. Only the reservation records are visited, without reading rows.
func (s *pebbleStore) verifyV4GenerationQuota(ctx context.Context) error {
	raw, err := readV4Metadata(ctx, s, []byte(generationPrefix+"usage"))
	var want GenerationCapacity
	if err == nil {
		want, err = decodeCapacity(raw)
	}
	if err != nil && !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	var measured GenerationCapacity
	budget := newV4ControlBudget()
	err = s.measureV4CapacityRange(generationPrefix+"r", &budget, func(key, value []byte) error {
		if err := measured.addV4GenerationReservation(key, value); err != nil {
			return err
		}
		if measured.Rows > want.Rows || measured.Bytes > want.Bytes {
			return ErrInvalidExportBudget
		}
		return nil
	})
	if err != nil || measured != want {
		return errors.Join(ErrInvalidExportBudget, err)
	}
	return nil
}

// Fold the same reservation encoding for native Pebble ranges and streamed snapshots.
func (c *GenerationCapacity) addV4GenerationReservation(key, value []byte) error {
	room, err := decodeCapacity(value)
	if err != nil || len(key) != sha256.Size {
		return errors.Join(ErrInvalidExportBudget, err)
	}
	charge := generationQuotaCharge(room)
	if charge.Rows > maxSnapshotVersionCount-c.Rows || charge.Bytes > uint64(max(0, maxSnapshotValueSize))-c.Bytes {
		return ErrInvalidExportBudget
	}
	c.Rows += charge.Rows
	c.Bytes += charge.Bytes
	return nil
}

func generationQuotaCharge(c GenerationCapacity) GenerationCapacity {
	const overheadRows = 2
	const keyBytes = len(generationPrefix) + 1 + sha256.Size
	overhead := uint64(overheadRows*(keyBytes+v4ControlFieldPairBytes) + 2*v4SequenceBytes + generationProgressSize)
	return GenerationCapacity{Rows: c.Rows + overheadRows, Bytes: c.Bytes + overhead}
}

func (t *MigrationV4Transfer) rowKey(raw []byte, ts uint64) ([]byte, bool) {
	key := encodeMVCCV2Key(t.generationKey('d'), raw, ts)
	// Escaping NULs can double the physical key. Overflow rows retain
	// the complete key for exact comparison; the digest is only a locator.
	// Range order comes from the authenticated event directory.
	if len(key) > maxSnapshotKeySize-len(RaftControlMetadataPrefix) {
		hash := sha256.Sum256(raw)
		return binary.BigEndian.AppendUint64(append(t.generationKey('o'), hash[:]...), ^ts), true
	}
	return key, false
}

func validV4EventKey(key []byte) bool {
	if len(key) <= maxSnapshotKeySize {
		return true
	}
	if len(key) > maxSnapshotKeySize+dynamoItemReceiptKeyEnvelope {
		return false
	}
	primary := DynamoItemReceiptPrimary(key)
	return primary != nil && len(primary) <= maxSnapshotKeySize
}

func (t *MigrationV4Transfer) rowRecord(e *v4.Event) ([]byte, []byte, error) {
	if e.Kind < v4.Value || e.Kind > v4.Absent || !validV4EventKey(e.RawKey) {
		return nil, nil, errV4Stream
	}
	key, overflow := t.rowKey(e.RawKey, e.OriginalTS)
	value := binary.BigEndian.AppendUint64([]byte{byte(e.Kind)}, e.ExpireAt)
	if overflow {
		value = append(binary.AppendUvarint(value, uint64(len(e.RawKey))), e.RawKey...)
	}
	if len(e.Payload) > maxSnapshotValueSize-len(value) {
		return nil, nil, ErrValueTooLarge
	}
	return key, append(value, e.Payload...), nil
}

// Mirror each verified page in the same indexed batch as its cursor.
// No row is visible through the ordinary MVCC namespace.
func (t *MigrationV4Transfer) appendGenerationPage(page *v4.Page) error {
	key := t.generationKey('p')
	raw, err := readV4Metadata(t.ctx, t.st, key)
	if errors.Is(err, ErrKeyNotFound) {
		if _, err := readV4Metadata(t.ctx, t.st, t.generationKey('r')); errors.Is(err, ErrKeyNotFound) {
			return nil
		}
		return errV4Stream
	}
	if err != nil || len(raw) != generationProgressSize {
		return errors.Join(errV4Stream, err)
	}
	if binary.BigEndian.Uint64(raw[2*v4SequenceBytes:]) != page.Sequence-1 {
		return errV4Stream
	}
	remaining, err := decodeCapacity(raw[:2*v4SequenceBytes])
	if err != nil {
		return err
	}
	for _, e := range page.OrderedEvents.Events {
		if err := t.putGenerationRow(e, &remaining); err != nil {
			return err
		}
	}
	return stageV4Metadata(t.ctx, t.st, key, binary.BigEndian.AppendUint64(remaining.encode(), page.Sequence))
}

func (t *MigrationV4Transfer) putGenerationRow(e *v4.Event, remaining *GenerationCapacity) error {
	key, value, err := t.rowRecord(e)
	if err != nil {
		return err
	}
	cost := uint64(len(key) + len(value) + v4ControlFieldPairBytes)
	if remaining.Rows == 0 || cost > remaining.Bytes {
		return ErrInvalidExportBudget
	}
	if _, err := readV4Metadata(t.ctx, t.st, key); !errors.Is(err, ErrKeyNotFound) {
		return errors.Join(errV4Stream, err)
	}
	remaining.Rows--
	remaining.Bytes -= cost
	return stageV4Metadata(t.ctx, t.st, key, value)
}

// VerifyRows compares the private copy with the authenticated export
// before promotion or after restore. An incomplete copy is not absence.
func (g *MigrationGeneration) VerifyRows() error {
	t := &g.transfer
	if err := t.generationScope(); err != nil {
		return err
	}
	raw, err := readV4Metadata(t.ctx, t.st, t.generationKey('r'))
	if err != nil {
		return generationReadError(err)
	}
	c, err := decodeCapacity(raw)
	if err != nil {
		return err
	}
	for i := uint64(1); i <= g.pages; i++ {
		events, err := g.events(i)
		if err != nil {
			return err
		}
		for _, e := range events {
			if err := t.verifyGenerationRow(e, &c); err != nil {
				return err
			}
		}
	}
	return t.verifyRowProgress(c)
}

func (t *MigrationV4Transfer) verifyRowProgress(c GenerationCapacity) error {
	last, _, err := t.job.progress(t.ctx, t.st)
	if err != nil {
		return generationReadError(err)
	}
	progress, err := readV4Metadata(t.ctx, t.st, t.generationKey('p'))
	if err != nil || !bytes.Equal(progress, binary.BigEndian.AppendUint64(c.encode(), last)) {
		return generationReadError(err)
	}
	return nil
}

func (t *MigrationV4Transfer) verifyGenerationRow(e *v4.Event, c *GenerationCapacity) error {
	key, want, err := t.rowRecord(e)
	if err != nil {
		return err
	}
	got, err := readV4Metadata(t.ctx, t.st, key)
	if err != nil || !bytes.Equal(got, want) {
		return generationReadError(err)
	}
	cost := uint64(len(key) + len(want) + v4ControlFieldPairBytes)
	if c.Rows == 0 || cost > c.Bytes {
		return ErrInvalidExportBudget
	}
	c.Rows--
	c.Bytes -= cost
	return nil
}
