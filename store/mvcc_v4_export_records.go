package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

const v4SourceExportPrefix = "migration-v4/export/"
const v4SourceTerminalSlot = math.MaxUint64

// StageV4SourceTerminal reserves the bracket's terminal slot for the exact
// header and seal digests beside the final checkpoint in the same entry.
func StageV4SourceTerminal(ctx context.Context, st RaftControlMetadataStore, job, bracket uint64, digests [64]byte) error {
	return stageV4SourceExportRecord(ctx, st, job, bracket, v4SourceTerminalSlot, digests[:])
}

func ReadV4SourceTerminal(ctx context.Context, st RaftControlMetadataStore, job, bracket uint64) ([64]byte, error) {
	var digests [64]byte
	raw, err := readV4Metadata(ctx, st, v4SourceExportKey(job, bracket, v4SourceTerminalSlot))
	if err != nil {
		return digests, err
	}
	if len(raw) != len(digests) {
		return digests, errV4StoredCapacity
	}
	copy(digests[:], raw)
	return digests, nil
}

func v4SourceExportKey(job, bracket, sequence uint64) []byte {
	key := binary.BigEndian.AppendUint64([]byte(v4SourceExportPrefix), job)
	key = binary.BigEndian.AppendUint64(key, bracket)
	return binary.BigEndian.AppendUint64(key, sequence)
}

func ReadV4SourceExportRecord(ctx context.Context, st RaftControlMetadataStore, job, bracket, sequence uint64) ([]byte, error) {
	return readV4Metadata(ctx, st, v4SourceExportKey(job, bracket, sequence))
}

// StageV4SourceExportRecord spends only this bracket's committed allowance.
// Sequence zero holds the immutable prepared opening and profile.
func StageV4SourceExportRecord(ctx context.Context, st RaftControlMetadataStore, job, bracket, sequence uint64, raw []byte) error {
	if sequence == v4SourceTerminalSlot {
		return ErrInvalidExportBudget
	}
	return stageV4SourceExportRecord(ctx, st, job, bracket, sequence, raw)
}

func stageV4SourceExportRecord(ctx context.Context, st RaftControlMetadataStore, job, bracket, sequence uint64, raw []byte) error {
	if !v4IndexedScope(ctx, st).active() || !validV4SourceExportRecord(job, bracket, raw) {
		return ErrRaftControlScopeRequired
	}
	key := v4SourceExportKey(job, bracket, sequence)
	prior, err := readV4Metadata(ctx, st, key)
	if err == nil {
		if !bytes.Equal(prior, raw) {
			return ErrMigrationOwnership
		}
		return nil
	}
	if !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	budget, err := v4JobAdmissionBudget(ctx, st, job, bracket, false, 0)
	if err != nil {
		return err
	}
	if !budget.canRecordV4SourceExport(job, bracket, sequence) {
		return ErrInvalidExportBudget
	}
	budget.add(len(key), len(raw))
	if err := budget.stage(ctx, st); err != nil {
		return err
	}
	return stageV4Metadata(ctx, st, key, raw)
}

func validV4SourceExportRecord(job, bracket uint64, raw []byte) bool {
	return job != 0 && bracket != 0 && len(raw) != 0
}

func (b v4ControlBudget) canRecordV4SourceExport(job, bracket, sequence uint64) bool {
	return b.job == job && b.bracket == bracket && b.jobV2 && (sequence <= b.maxPages || sequence == v4SourceTerminalSlot)
}

func VerifyV4SourceExportPage(codec v4.Codec, local MigrationV4BracketProjection, limits MigrationV4PageLimits,
	page *v4.Page, evidence MigrationV4PageEvidence,
) error {
	projection, err := newV4Projection(codec, local.Header, &local)
	if err != nil {
		return err
	}
	if err := limits.checkEventBudget(page); err != nil {
		return err
	}
	if err := projection.validateProjectedPage(page); err != nil {
		return errors.Join(ErrMigrationOwnership, err)
	}
	staging := &v4Staging{v4AliasProjection: projection}
	err = staging.verifyScanPositions(page, evidence, limits)
	if errors.Is(err, errV4Stream) {
		return errors.Join(ErrMigrationOwnership, err)
	}
	return err
}
