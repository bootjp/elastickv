package adapter

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

func (s *DistributionServer) committedV4PrepareCut(ctx context.Context, job uint64) (distribution.V4PrepareCut, func(), error) {
	if s.readTracker == nil {
		return distribution.V4PrepareCut{}, nil, errors.WithStack(store.ErrNotSupported)
	}
	snapshot, release, err := s.loadCommittedMigrationPartitionCatalog(ctx)
	if err != nil {
		return distribution.V4PrepareCut{}, nil, err
	}
	cut, err := pinnedPrepareCut(ctx, s.catalog, snapshot, job)
	if err != nil {
		release()
		return distribution.V4PrepareCut{}, nil, err
	}
	return cut, release, nil
}

func pinnedPrepareCut(ctx context.Context, catalog *distribution.CatalogStore, snapshot distribution.CatalogSnapshot, job uint64) (distribution.V4PrepareCut, error) {
	c, err := catalog.ReadV4PrepareCutAt(ctx, job, snapshot.ReadTS)
	if err != nil || c.Job.FenceCatalogVersion != snapshot.Version {
		return distribution.V4PrepareCut{}, errors.Join(distribution.ErrCatalogSplitJobConflict, err)
	}
	if _, err := pinnedV4Route(snapshot.Routes, c.Route, job); err != nil {
		return distribution.V4PrepareCut{}, err
	}
	return c, nil
}

// RecordV4PreparePair is internal to the split coordinator. It records the
// participants' agreement, not a grant to import, serve or retire data.
func (s *DistributionServer) RecordV4PreparePair(ctx context.Context, job uint64, attempt [32]byte, source, target store.V4PreparedCut) error {
	d, err := store.V4DecisionFromCuts(source, target, job, attempt)
	if err != nil {
		return errors.WithStack(err)
	}
	c, release, err := s.committedV4PrepareCut(ctx, job)
	if err != nil {
		return errors.WithStack(err)
	}
	defer release()
	op, err := preparePairOperation(c, d)
	if err != nil {
		return err
	}
	if _, err := preparedTransferPlan(c, d, source, target); err != nil {
		return err
	}
	if op == nil {
		return nil
	}
	_, err = s.coordinator.Dispatch(ctx, op)
	return errors.Wrap(err, "record migration prepare pair")
}

func preparePairOperation(c distribution.V4PrepareCut, d store.V4PrepareDecision) (*kv.OperationGroup[kv.OP], error) {
	raw, err := c.EncodeDecision(d)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if c.Decision != nil {
		old, err := c.EncodeDecision(*c.Decision)
		if err != nil || !bytes.Equal(old, raw) {
			return nil, errors.Join(distribution.ErrCatalogSplitJobConflict, err)
		}
		return nil, nil
	}
	return &kv.OperationGroup[kv.OP]{
		Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: distribution.CatalogV4PrepareKey(d.JobID), Value: raw}},
		IsTxn: true, StartTS: c.ReadTS, ReadKeys: c.ReadKeys(),
	}, nil
}

// RecoverV4PreparePair verifies the catalog witness against fresh local
// snapshots. A successful read cannot replace revalidation at indexed apply.
func (s *DistributionServer) RecoverV4PreparePair(ctx context.Context, job uint64, attempt [32]byte, source, target store.V4PreparedReader) (store.MVCCHistoryHold, store.MVCCHistoryHold, error) {
	c, release, err := s.committedV4PrepareCut(ctx, job)
	if err != nil {
		return store.MVCCHistoryHold{}, store.MVCCHistoryHold{}, errors.Join(distribution.ErrCatalogSplitJobConflict, err)
	}
	release() // The decoded decision owns its data. Never pin the root across participant reads.
	if c.Decision == nil || c.Decision.Attempt != attempt {
		return store.MVCCHistoryHold{}, store.MVCCHistoryHold{}, errors.WithStack(distribution.ErrCatalogSplitJobConflict)
	}
	left, right, err := c.Decision.RecoverV4Holds(ctx, source, target)
	return left, right, errors.Wrapf(err, "recover migration job %d prepare pair", job)
}
