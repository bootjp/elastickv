package distribution

import (
	"context"
	"encoding/binary"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// MigrationV4Job records catalog progress. An applied terminal catalog
// decision authorizes the separate participant publication and cleanup.
type MigrationV4Job struct {
	Cut                                MigrationCut
	Phase                              SplitJobPhase
	ReservationTS, DecisionTS, Version uint64
}

func (s *CatalogStore) MigrationV4JobAt(ctx context.Context, ts, id uint64) (MigrationV4Job, bool, error) {
	reservation, err := store.GetVersionAt(ctx, s.store, reservationKey(id), ts)
	if errors.Is(err, store.ErrKeyNotFound) {
		return MigrationV4Job{}, false, nil
	}
	if err != nil {
		return MigrationV4Job{}, false, errors.WithStack(err)
	}
	job, err := s.resolveMigrationV4Job(ctx, ts, id, reservation.Value)
	job.ReservationTS = reservation.TS
	return job, err == nil, err
}

func (s *CatalogStore) resolveMigrationV4Job(ctx context.Context, ts, id uint64, raw []byte) (MigrationV4Job, error) {
	cut, err := decodeReservation(id, raw)
	if err != nil {
		return MigrationV4Job{}, err
	}
	job := MigrationV4Job{Cut: cut, Phase: SplitJobPhaseFence, Version: cut.Version}
	if abort, found, err := s.MigrationAbortAt(ctx, id, ts); err != nil || found {
		if err != nil {
			return job, err
		}
		return s.v4TerminalJobAt(ctx, ts, migrationAbortKey(id), job, SplitJobPhaseAbandoned, abort.Version)
	}
	if commit, found, err := s.MigrationDecisionAt(ctx, id, ts); err != nil || found {
		if err != nil {
			return job, err
		}
		job.Cut = commit.Cut
		return s.v4TerminalJobAt(ctx, ts, decisionKey(id), job, SplitJobPhaseDone, commit.CommitVersion)
	}
	return job, nil
}

func (s *CatalogStore) v4TerminalJobAt(ctx context.Context, ts uint64, key []byte,
	job MigrationV4Job, phase SplitJobPhase, version uint64,
) (MigrationV4Job, error) {
	record, err := store.GetVersionAt(ctx, s.store, key, ts)
	if err != nil {
		return job, errors.WithStack(err)
	}
	job.Phase, job.Version, job.DecisionTS = phase, version, record.TS
	return job, nil
}

// ScanMigrationV4JobsAt returns one bounded page in reservation ID order.
func (s *CatalogStore) ScanMigrationV4JobsAt(ctx context.Context, ts, after uint64) ([]MigrationV4Job, error) {
	rows, err := s.scanV4JobRows(ctx, catalogV4ReservationPrefix, ts, after)
	if err != nil {
		return nil, err
	}
	out := make([]MigrationV4Job, 0, len(rows))
	for _, row := range rows {
		id := binary.BigEndian.Uint64(row.Key[len(catalogV4ReservationPrefix):])
		job, found, err := s.MigrationV4JobAt(ctx, ts, id)
		if err != nil || !found {
			return nil, errors.Join(ErrMigrationDecision, err)
		}
		out = append(out, job)
	}
	return out, nil
}
