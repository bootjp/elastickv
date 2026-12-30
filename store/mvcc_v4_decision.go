package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

const (
	v4DecisionPrefix = "migration-v4/decision/"
	v4AbortPrefix    = "migration-v4/participant-abort/"
)

func participantDecisionKey(job uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(v4DecisionPrefix), job)
}

// StageParticipantDecision retains the canonical catalog decision in the
// participant log. The typed apply handler authenticates it before staging.
// A decision alone never grants ownership or changes the read generation.
func StageParticipantDecision(ctx context.Context, st RaftControlMetadataStore, job uint64, raw []byte) error {
	if job == 0 || len(raw) == 0 || !v4IndexedScope(ctx, st).active() {
		return ErrMigrationOwnership
	}
	key := participantDecisionKey(job)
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
	budget, err := v4JobAdmissionBudget(ctx, st, job, 0, false, 0)
	if err != nil {
		return err
	}
	budget.add(len(key), len(raw))
	if err := budget.stage(ctx, st); err != nil {
		return err
	}
	return stageV4Metadata(ctx, st, key, raw)
}

func ParticipantDecision(ctx context.Context, st RaftControlMetadataStore, job uint64) ([]byte, error) {
	return readV4Metadata(ctx, st, participantDecisionKey(job))
}

// StoredGeneration resolves only the exact bracket named by a local decision.
// The owner, header, projection and seal are rechecked in the eventual read.
func StoredGeneration(ctx context.Context, st RaftControlMetadataStore, job, bracket uint64, digest [sha256.Size]byte) ([]byte, GenerationCapacity, error) {
	slot := v4JobKey(&v4.JobHeader{JobID: job, BracketID: bracket})
	header, err := readV4Metadata(ctx, st, v4MetadataKey(slot, 'h', 0))
	if err != nil {
		return nil, GenerationCapacity{}, generationReadError(err)
	}
	raw, err := readV4Metadata(ctx, st, append([]byte(generationPrefix+"r"), digest[:]...))
	if err != nil {
		return nil, GenerationCapacity{}, generationReadError(err)
	}
	capacity, err := decodeCapacity(raw)
	return header, capacity, err
}

const (
	v4SourcePreparationPrefix = "migration-v4/source-prepare/"
	v4TargetPreparationPrefix = "migration-v4/target-prepare/"
)

func v4SourcePreparationReceiptKey(job uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(v4SourcePreparationPrefix), job)
}

func ReadV4SourcePreparationReceipt(ctx context.Context, st RaftControlMetadataStore, job uint64) ([]byte, error) {
	raw, err := readV4Metadata(ctx, st, v4SourcePreparationReceiptKey(job))
	if !errors.Is(err, ErrKeyNotFound) {
		return raw, err
	}
	_, quotaErr := readV4JobCapacity(ctx, st, job, 0)
	if quotaErr == nil {
		return nil, ErrInvalidExportBudget
	}
	if !errors.Is(quotaErr, ErrKeyNotFound) {
		return nil, quotaErr
	}
	return nil, err
}

func StageV4SourcePreparationReceipt(ctx context.Context, st RaftControlMetadataStore, job uint64, raw []byte) error {
	return stageV4PreparationReceipt(ctx, st, job, v4SourcePreparationReceiptKey(job), raw)
}

func v4TargetPreparationKey(job uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(v4TargetPreparationPrefix), job)
}

func ReadV4TargetPreparation(ctx context.Context, st RaftControlMetadataStore, job uint64) ([]byte, error) {
	return readV4Metadata(ctx, st, v4TargetPreparationKey(job))
}

// StageV4TargetPreparation stores the immutable target receipt, consuming
// the separate terminal allowance before returning success.
func StageV4TargetPreparation(ctx context.Context, st RaftControlMetadataStore, job uint64, raw []byte) error {
	return stageV4PreparationReceipt(ctx, st, job, v4TargetPreparationKey(job), raw)
}

func stageV4PreparationReceipt(ctx context.Context, st RaftControlMetadataStore, job uint64, key, raw []byte) error {
	if !v4IndexedScope(ctx, st).active() || len(raw) == 0 {
		return ErrRaftControlScopeRequired
	}
	if prior, err := readV4Metadata(ctx, st, key); !errors.Is(err, ErrKeyNotFound) {
		if err != nil {
			return err
		}
		if !bytes.Equal(prior, raw) {
			return ErrMigrationOwnership
		}
		return nil
	}
	budget, err := v4JobAdmissionBudget(ctx, st, job, 0, false, 0)
	if err != nil {
		return err
	}
	if budget.job != job || job == 0 {
		return ErrMigrationOwnership
	}
	budget.add(len(key), len(raw))
	if err := budget.stage(ctx, st); err != nil {
		return err
	}
	return stageV4Metadata(ctx, st, key, raw)
}

func v4ParticipantAbortKey(job uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(v4AbortPrefix), job)
}

// CheckV4ParticipantUndecided rejects re-preparation after a local terminal
// record, even if recovery has already removed the readiness guard.
func CheckV4ParticipantUndecided(ctx context.Context, st RaftControlMetadataStore, job uint64) error {
	for _, key := range [][]byte{participantDecisionKey(job), v4ParticipantAbortKey(job)} {
		_, err := readV4Metadata(ctx, st, key)
		if err == nil {
			return ErrMigrationOwnership
		}
		if !errors.Is(err, ErrKeyNotFound) {
			return err
		}
	}
	return nil
}

// V4TargetTerminalCapacity reserves the preparation receipt and both
// possible terminal decision records.
func V4TargetTerminalCapacity(job uint64, prepare, commit, abort int) V4ControlCapacity {
	abortKey := v4ParticipantAbortKey(job)
	const terminalRecords = 3
	return V4ControlCapacity{Records: terminalRecords, Bytes: int64(terminalRecords*v4ControlFieldPairBytes + len(v4TargetPreparationKey(job)) +
		len(participantDecisionKey(job)) + len(abortKey) + prepare + commit + abort)}
}
