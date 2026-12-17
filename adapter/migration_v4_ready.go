package adapter

import (
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// recordV4Ready records the caller's verified terminal chain digest at the root.
func (s *DistributionServer) recordV4Ready(ctx context.Context, verified distribution.SplitJob, d store.V4PrepareDecision, digest [32]byte) error {
	cut, release, err := s.committedV4PrepareCut(ctx, d.JobID)
	if err != nil {
		return err
	}
	defer release()
	if !distribution.SplitJobsEquivalent(verified, cut.Job) {
		return errors.WithStack(distribution.ErrCatalogSplitJobConflict)
	}
	value, err := s.catalog.V4ReadyValue(ctx, cut, d, digest)
	if err != nil || value == nil {
		return errors.WithStack(err)
	}
	key := distribution.CatalogV4ReadyKey(d.JobID)
	_, err = s.coordinator.Dispatch(ctx, &kv.OperationGroup[kv.OP]{
		IsTxn: true, StartTS: cut.ReadTS, ReadKeys: append(cut.ReadKeys(), key),
		Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: key, Value: value}},
	})
	return errors.Wrap(err, "record migration V4 ready witness")
}
