package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// The source checkpoint is a single replaceable control row per bracket.
// Its chain uses the target's exact V11 layout, including empty pages.
type v4ExportCheckpoint struct {
	Sequence                uint64
	Seed, Chain, Page, Next [sha256.Size]byte
}

func (h MVCCHistoryHold) MigrationV4HoldID() []byte {
	data := []byte("migration/v4/hold\x00")
	for _, n := range []uint64{h.Source.SourceGroupID, h.Source.JobID, h.Source.Generation, h.Source.Index, h.ConfigurationIndex, h.PrepareIndex, h.Floor} {
		data = binary.BigEndian.AppendUint64(data, n)
	}
	data = append(data, h.Source.Lineage[:]...)
	for _, field := range [][]byte{h.Start, h.End} {
		data = append(binary.AppendUvarint(data, uint64(len(field))), field...)
	}
	sum := sha256.Sum256(data)
	return sum[:]
}

func v4CursorDigest(cursor *v4.Cursor) [sha256.Size]byte {
	if cursor == nil {
		return [sha256.Size]byte{}
	}
	return sha256.Sum256(binary.BigEndian.AppendUint64(bytes.Clone(cursor.RawKey), cursor.OriginalTS))
}

func (t *MigrationV4Transfer) exportCheckpoint() (v4ExportCheckpoint, error) {
	profile, err := t.job.encodeProfile(t.limits)
	if err != nil {
		return v4ExportCheckpoint{}, err
	}
	seed := v4StreamSeed(t.job.header, profile)
	raw, err := readV4Metadata(t.ctx, t.st, t.job.key('x', 0))
	if errors.Is(err, ErrKeyNotFound) {
		return v4ExportCheckpoint{Seed: seed, Chain: seed}, nil
	}
	if err != nil {
		return v4ExportCheckpoint{}, err
	}
	c, err := decodeV4ExportCheckpoint(raw)
	if err != nil || c.Seed != seed {
		return v4ExportCheckpoint{}, errors.Join(errV4Stream, err)
	}
	return c, nil
}

func decodeV4ExportCheckpoint(raw []byte) (v4ExportCheckpoint, error) {
	var c v4ExportCheckpoint
	if len(raw) != binary.Size(c) {
		return c, errV4Stream
	}
	if err := binary.Read(bytes.NewReader(raw), binary.BigEndian, &c); err != nil {
		return c, errors.WithStack(err)
	}
	if c.Sequence == 0 || c.Seed == [32]byte{} || c.Chain == [32]byte{} || c.Page == [32]byte{} {
		return c, errV4Stream
	}
	return c, nil
}

// StageExportPage is for indexed source apply only. The command supplies the
// expected digest, not page contents. Every applying member reconstructs the
// page locally. No response may be forwarded before the enclosing entry commits.
func (t *MigrationV4Transfer) StageExportPage(seq uint64, prior *v4.Cursor, expected [32]byte) ([]byte, error) {
	if v4IndexedScope(t.ctx, t.st) == nil {
		return nil, ErrRaftControlScopeRequired
	}
	if t.source == nil || seq == 0 || expected == [32]byte{} {
		return nil, ErrMigrationOwnership
	}
	if err := t.checkExportParticipant(); err != nil {
		return nil, err
	}
	return t.stageCheckedExport(seq, prior, expected)
}

func (t *MigrationV4Transfer) stageCheckedExport(seq uint64, prior *v4.Cursor, expected [32]byte) ([]byte, error) {
	c, err := t.exportCheckpoint()
	if err != nil {
		return nil, err
	}
	if !c.accepts(seq, prior, expected) {
		return nil, errV4Stream
	}
	raw, evidence, err := t.ExportPageEvidence(seq, prior)
	if err != nil || evidence.Digest != expected {
		return nil, errors.Join(errV4Stream, err)
	}
	if seq == c.Sequence {
		return raw, nil
	}
	if err := t.advanceExport(c, raw, expected); err != nil {
		return nil, err
	}
	return raw, nil
}

func (c v4ExportCheckpoint) accepts(seq uint64, prior *v4.Cursor, expected [32]byte) bool {
	if c.Sequence == seq {
		return c.Page == expected
	}
	if c.Sequence > 0 && c.Next == [32]byte{} {
		return false
	}
	return seq == c.Sequence+1 && c.Next == v4CursorDigest(prior)
}

func (t *MigrationV4Transfer) checkExportParticipant() error {
	ok, err := dedicatedV4ControlEnabled(t.ctx, t.st)
	if err != nil || !ok {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	h := t.job.identity
	key := v4ParticipantKey(h.JobID)
	raw, err := readV4Metadata(t.ctx, t.st, key)
	if err != nil {
		return err
	}
	var participant v4SnapshotParticipant
	if err := participant.read(key, raw); err != nil {
		return err
	}
	p := participant.receipt.Prepare
	if !p.matchesExport(h, t.limits) {
		return errV4ParticipantEvidence
	}
	return t.verifyExportCut(participant)
}

func (t *MigrationV4Transfer) verifyExportCut(participant v4SnapshotParticipant) error {
	applied, err := v4ParticipantApplied(t.ctx)
	if err != nil {
		return err
	}
	rows, ok := t.st.(v4RecoveryRows)
	if !ok {
		return ErrNotSupported
	}
	var marks MVCCHistoryWatermarks
	switch sc := v4IndexedScope(t.ctx, t.st).(type) {
	case *memoryRaftEntry:
		if err := participant.receipt.checkSourceOwner(sc.staged.migrationOwnership, sc.staged.migrationPartitions); err != nil {
			return err
		}
		marks.Committed = sc.staged.minRetainedTS
	case *raftEntryScope:
		if err := sc.store.verifyV4SourceOwner(sc.batch, participant.receipt); err != nil {
			return err
		}
		sc.store.mtx.RLock()
		marks.Committed = sc.store.minRetainedTS
		marks.Pending = sc.store.pendingMinRetainedTS
		sc.store.mtx.RUnlock()
	default:
		return ErrRaftControlScopeRequired
	}
	if err := participant.verify(t.ctx, rows, applied, marks); err != nil {
		return err
	}
	return participant.checkRecoveryConfiguration(t.ctx, rows, participant.receipt.Prepare.Source, applied)
}

func (p v4ParticipantPrepare) matchesExport(h *v4.JobHeader, limits MigrationV4PageLimits) bool {
	return p.Role == v4SourceRole && p.Profile == limits && p.ConfigurationIndex == h.SourceConfigurationIndex &&
		p.Source.Group == h.SourceGroupID && bytes.Equal(p.Hold.Source.Lineage[:], h.SourceLineage) &&
		p.Target.Group == h.TargetGroupID && p.matchesExportRange(h)
}

func (p v4ParticipantPrepare) matchesExportRange(h *v4.JobHeader) bool {
	return bytes.Equal(p.Hold.MigrationV4HoldID(), h.SourceHoldID) && p.OwnershipGeneration == h.OwnershipGeneration && p.Cut == h.FencedCut && p.Hold.Floor == h.HistoryFloor &&
		bytes.Equal(p.ChildStart, h.RouteStart) && bytes.Equal(p.ChildEnd, h.RouteEnd) && (p.ChildEnd == nil) == (h.RouteEnd == nil)
}

func (t *MigrationV4Transfer) advanceExport(c v4ExportCheckpoint, raw []byte, digest [32]byte) error {
	var page v4.Page
	if err := t.job.codec.DecodePage(raw, &page); err != nil {
		return errors.WithStack(err)
	}
	key := t.job.key('x', 0)
	if c.Sequence == 0 {
		budget, err := v4AdmissionBudget(t.ctx, t.st, false)
		if err != nil || !budget.certified {
			return errors.Join(ErrInvalidExportBudget, err)
		}
		budget.add(len(key), binary.Size(c))
		if err := budget.stage(t.ctx, t.st); err != nil {
			return err
		}
	}
	c.Sequence, c.Page, c.Next = page.Sequence, digest, v4CursorDigest(page.NextCursor)
	c.Chain = v4PageChain(c.Chain, digest, len(page.OrderedEvents.Events) != 0)
	if err := t.advanceSealProgress(c, &page); err != nil {
		return err
	}
	raw, err := binary.Append(nil, binary.BigEndian, c)
	if err != nil {
		return errors.WithStack(err)
	}
	return stageV4Metadata(t.ctx, t.st, key, raw)
}
