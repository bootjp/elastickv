package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

func participantDecisionKey(job uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte("migration-v4/decision/"), job)
}

// StageParticipantDecision retains the canonical catalog decision in the
// participant log. The typed apply handler authenticates it before staging.
// A decision alone never grants ownership or changes the read generation.
func StageParticipantDecision(ctx context.Context, st RaftControlMetadataStore, job uint64, raw []byte) error {
	scope := v4IndexedScope(ctx, st)
	if job == 0 || len(raw) == 0 || scope == nil {
		return ErrMigrationOwnership
	}
	if sc, ok := scope.(*raftEntryScope); ok && sc.v4DecisionJob != 0 && sc.v4DecisionJob != job {
		return sc.fail(ErrMigrationOwnership)
	}
	if err := stageParticipantDecision(ctx, st, job, raw); err != nil {
		return err
	}
	if sc, ok := scope.(*raftEntryScope); ok {
		sc.v4DecisionJob = job
	}
	return nil
}

func stageParticipantDecision(ctx context.Context, st RaftControlMetadataStore, job uint64, raw []byte) error {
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
	budget, err := v4AdmissionBudget(ctx, st, false)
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
