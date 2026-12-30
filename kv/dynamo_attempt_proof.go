package kv

import (
	"context"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// ResolveDynamoAttempt checks every dispatch that could have committed the
// same one-phase item write. A false result without error requires a later
// write that prevents the original snapshot from ever applying. Without
// a candidate timestamp (lost forwarded reply), only success is provable.
func ResolveDynamoAttempt(ctx context.Context, st store.MVCCStore, req *OperationGroup[OP], candidates []uint64) (bool, error) {
	if req == nil || req.StartTS == 0 || len(req.TxnAttemptID) != txnAttemptIDSize || len(req.Elems) == 0 {
		return false, ErrTransactionOutcomeUnknown
	}
	primary := transactionPrimaryKey(req.Elems, req.PrimaryKey)
	if len(primary) == 0 {
		return false, ErrTransactionOutcomeUnknown
	}
	local, err := dynamoReceiptStore(ctx, st, primary, req.ObservedRouteVersion)
	if err != nil {
		return false, errors.Join(ErrTransactionOutcomeUnknown, err)
	}
	landed, err := resolveDynamoAttempt(ctx, local, req, primary, candidates)
	if err != nil {
		return false, errors.Join(ErrTransactionOutcomeUnknown, err)
	}
	if !receiptRouteUnchanged(st, req.ObservedRouteVersion) {
		return false, ErrTransactionOutcomeUnknown
	}
	return landed, nil
}

func receiptRouteUnchanged(st store.MVCCStore, observed uint64) bool {
	if leader, ok := st.(*LeaderRoutedStore); ok {
		st = leader.local
	}
	s, ok := st.(*ShardStore)
	if !ok {
		return true
	}
	version, tracked := DecodeObservedRouteVersion(observed)
	return tracked && version == s.ReadFenceRouteVersion()
}

func dynamoReceiptStore(ctx context.Context, st store.MVCCStore, primary []byte, observed uint64) (store.MVCCStore, error) {
	if leader, ok := st.(*LeaderRoutedStore); ok {
		if leader.local == nil {
			return nil, ErrTransactionOutcomeUnknown
		}
		if _, sharded := leader.local.(*ShardStore); !sharded && !leader.leaderOKForKey(ctx, primary) && !leader.tryLinearizableFence(ctx) {
			return nil, ErrTransactionOutcomeUnknown
		}
		st = leader.local
	}
	s, sharded := st.(*ShardStore)
	if !sharded {
		return st, nil
	}
	return s.dynamoReceiptStore(ctx, primary, observed)
}

func (s *ShardStore) dynamoReceiptStore(ctx context.Context, primary []byte, observed uint64) (store.MVCCStore, error) {
	version, tracked := DecodeObservedRouteVersion(observed)
	if !tracked {
		return nil, ErrTransactionOutcomeUnknown
	}
	if err := s.awaitReadRouteVersion(ctx, version); err != nil {
		return nil, err
	}
	_, group, current, ok := s.routeAndGroupForKeyWithVersion(primary)
	if !ok || group == nil || group.Store == nil || current != version {
		return nil, ErrTransactionOutcomeUnknown
	}
	if !gatherItemReceiptReadFence(ctx, group) || s.ReadFenceRouteVersion() != version {
		return nil, ErrTransactionOutcomeUnknown
	}
	return group.Store, nil
}

func gatherItemReceiptReadFence(ctx context.Context, group *ShardGroup) bool {
	engine := engineForGroup(group)
	if engine == nil {
		return true
	}
	if isLeaderEngine(engine) {
		return isLinearizableRaftLeader(ctx, engine) || tryEngineLinearizableFence(ctx, engine)
	}
	// The leader supplies a quorum read index. A follower must apply through
	// that index before it can observe either receipts or format markers.
	ctx, cancel := context.WithTimeout(ctx, leaderForwardTimeout)
	defer cancel()
	return waitForAppliedLeaseRead(ctx, group)
}

func resolveDynamoAttempt(ctx context.Context, st store.MVCCStore, req *OperationGroup[OP], primary []byte, candidates []uint64) (bool, error) {
	if len(candidates) == 0 {
		return confirmForwardedDynamoAttempt(ctx, st, req, primary)
	}
	// Read the OCC barrier first. A subsequent negative receipt read alone
	// could otherwise race the delayed commit we are trying to rule out.
	latest, exists, err := st.LatestCommitTS(ctx, primary)
	if err != nil {
		return false, errors.WithStack(err)
	}
	meta := TxnMeta{PrimaryKey: primary, AttemptID: req.TxnAttemptID, DynamoItemReceipt: req.DynamoItemReceipt}
	found, err := probeDynamoReceipts(ctx, st, meta, req.StartTS, candidates)
	if found || err != nil {
		return found, err
	}
	if !exists || latest <= req.StartTS {
		return false, ErrTransactionOutcomeUnknown
	}
	if err := rejectCandidateVersions(ctx, st, req.Elems, candidates); err != nil {
		return false, err
	}
	// Exact point probes do not distinguish a missing version from one
	// pruned after a receiptless downgrade. Check the read horizon last,
	// including compaction in progress. Visibility itself is irrelevant.
	_, err = st.ExistsAt(ctx, primary, req.StartTS)
	return false, errors.WithStack(err)
}

func confirmForwardedDynamoAttempt(ctx context.Context, st store.MVCCStore, req *OperationGroup[OP], primary []byte) (bool, error) {
	// A forwarded proof needs a pinned route at ingress and after the read.
	if req.ObservedRouteVersion == 0 || req.CommitTS != 0 || req.PrevCommitTS != 0 {
		return false, ErrTransactionOutcomeUnknown
	}
	meta := TxnMeta{PrimaryKey: primary, AttemptID: req.TxnAttemptID, DynamoItemReceipt: req.DynamoItemReceipt}
	key := meta.attemptReceiptKey()
	ts, ok, err := st.LatestCommitTS(ctx, key)
	if err != nil || !ok || ts <= req.StartTS {
		return false, errors.Join(ErrTransactionOutcomeUnknown, err)
	}
	matched, err := txnReceiptAtKey(ctx, st, meta.AttemptID, ts, key)
	if err != nil || !matched {
		return false, errors.Join(ErrTransactionOutcomeUnknown, err)
	}
	return true, nil
}

func probeDynamoReceipts(ctx context.Context, st store.MVCCStore, meta TxnMeta, startTS uint64, candidates []uint64) (bool, error) {
	key := meta.attemptReceiptKey()
	for _, ts := range candidates {
		if ts <= startTS {
			return false, ErrTransactionOutcomeUnknown
		}
		found, probeErr := txnReceiptAtKey(ctx, st, meta.AttemptID, ts, key)
		if found {
			return true, nil
		}
		if probeErr != nil {
			return false, probeErr
		}
	}
	return meta.receiptLatestForRetry(ctx, st, startTS)
}

// A downgraded or foreign write at a candidate timestamp is ambiguous even
// if every user byte happens to match. Only a receipt can prove success.
func rejectCandidateVersions(ctx context.Context, st store.MVCCStore, elems []*Elem[OP], candidates []uint64) error {
	for _, e := range elems {
		if e == nil || len(e.Key) == 0 {
			return ErrTransactionOutcomeUnknown
		}
		for _, ts := range candidates {
			exists, err := st.CommittedVersionAt(ctx, e.Key, ts)
			if err != nil {
				return errors.WithStack(err)
			}
			if exists {
				return ErrTransactionOutcomeUnknown
			}
		}
	}
	return nil
}
