package adapter

import (
	"context"

	"github.com/bootjp/elastickv/kv"
	"github.com/cockroachdb/errors"
)

// WithSQSOnePhaseTxnDedup enables receipt-based outcome resolution for
// standard SendMessageBatch. FIFO has its own per-message dedup protocol.
func WithSQSOnePhaseTxnDedup(enabled bool) SQSServerOption {
	return func(s *SQSServer) { s.onePhaseTxnDedup = enabled }
}

// WithSQSTxnAttemptCapabilityGate checks activation on the group owning
// the primary. The Raft owner validates membership again before append.
func WithSQSTxnAttemptCapabilityGate(gate func(context.Context, []byte) error) SQSServerOption {
	return func(s *SQSServer) { s.txnAttemptCapabilityGate = gate }
}

// Capture the catalog before reading the queue. A V4 dispatch can use
// the version-zero sentinel, which an untracked store must never emit.
func (s *SQSServer) batchRouteVersion() uint64 {
	if !s.onePhaseTxnDedup {
		return 0
	}
	source, ok := s.store.(interface{ ReadFenceRouteVersion() uint64 })
	if !ok {
		return 0
	}
	if v := source.ReadFenceRouteVersion(); v != 0 {
		return v
	}
	return kv.ObservedRouteVersionZero
}

// Return retry only when it is safe to validate the entries against a
// new queue snapshot. An unclassified conflict can follow a commit.
func (s *SQSServer) dispatchStandardBatch(ctx context.Context, req *kv.OperationGroup[kv.OP], route uint64) (bool, error) {
	if !s.onePhaseTxnDedup {
		err := s.dispatchSQSMutation(ctx, req)
		if isRetryableTransactWriteError(err) {
			return true, nil
		}
		return false, err
	}
	primary := kv.PrimaryKeyForElems(req.Elems)
	if err := s.prepareBatchReceipt(ctx, req, primary, route); err != nil {
		return false, err
	}
	if route != s.batchRouteVersion() {
		return true, nil
	}
	err := s.dispatchSQSMutation(ctx, req)
	if err != nil && mixedMutationDispatchFailure(err) {
		return false, errors.WithStack(errors.Join(kv.ErrTransactionOutcomeUnknown, err))
	}
	if !isRetryableTransactWriteError(err) {
		return false, err
	}
	if kv.IsCertifiedOnePhaseConflict(err) || kv.IsMutationNotAdmitted(err) {
		return true, nil
	}
	return false, s.confirmBatchReceipt(ctx, req, primary, route)
}

func (s *SQSServer) prepareBatchReceipt(ctx context.Context, req *kv.OperationGroup[kv.OP], primary []byte, route uint64) error {
	active, err := s.batchReceiptsActive(ctx, primary)
	if err != nil {
		return err
	}
	if !active {
		// A first legacy write is safe, but it cannot be replayed
		// after an ambiguous result. Keep the old wire encoding.
		if route != kv.ObservedRouteVersionZero {
			req.ObservedRouteVersion = route
		}
		return nil
	}
	id, err := newTxnAttemptID()
	if err != nil {
		return err
	}
	ts, err := kv.NextTimestampAfterThrough(ctx, s.coordinator, req.StartTS, "sqs batch: allocate commit timestamp")
	if err != nil {
		return errors.WithStack(err)
	}
	req.TxnAttemptID = id
	req.CommitTS = ts
	req.ObservedRouteVersion = route
	return nil
}

func (s *SQSServer) batchReceiptsActive(ctx context.Context, primary []byte) (bool, error) {
	if !s.coordinator.IsLeaderForKey(primary) {
		// HTTP ingress follows the default group. When another node
		// owns SQS, leave the timestamp to the normal forwarding path.
		if !s.coordinator.IsLeader() {
			return false, errors.WithStack(kv.ErrLeaderNotFound)
		}
		return false, nil
	}
	if s.txnAttemptCapabilityGate == nil {
		return true, nil
	}
	err := s.txnAttemptCapabilityGate(ctx, primary)
	switch {
	case err == nil:
		return true, nil
	case mixedMutationDispatchFailure(err):
		return false, errors.WithStack(errors.Join(kv.ErrTransactionOutcomeUnknown, err))
	case errors.Is(err, kv.ErrTxnAttemptInactive):
		return false, nil
	default:
		return false, errors.WithStack(err)
	}
}

func (s *SQSServer) ownsBatchRoute(primary []byte, route uint64) bool {
	return route == s.batchRouteVersion() && s.coordinator.IsLeaderForKey(primary)
}

// The first proposal may have fallen back to legacy encoding after a
// membership change. Absence of a receipt never proves non-commit.
// A matching exact receipt already proves the whole batch, even when a
// newer send replaced the latest receipt on the same route.
func (s *SQSServer) confirmBatchReceipt(ctx context.Context, req *kv.OperationGroup[kv.OP], primary []byte, route uint64) error {
	if len(req.TxnAttemptID) != txnAttemptIDSize || !s.ownsBatchRoute(primary, route) {
		return errors.WithStack(kv.ErrTransactionOutcomeUnknown)
	}
	var committed bool
	var err error
	if reader, ok := s.store.(kv.TxnAttemptReader); ok {
		committed, err = reader.TxnAttemptCommitted(ctx, req.TxnAttemptID, req.CommitTS, primary)
	} else if route == 0 {
		// An unsharded local store does not route receipt lookups.
		if err = s.coordinator.VerifyLeaderForKey(ctx, primary); err == nil {
			committed, err = kv.TxnAttemptCommitted(ctx, s.store, req.TxnAttemptID, req.CommitTS, primary)
		}
	}
	if err != nil {
		return errors.WithStack(errors.Join(kv.ErrTransactionOutcomeUnknown, err))
	}
	if !committed || !s.ownsBatchRoute(primary, route) {
		return errors.WithStack(kv.ErrTransactionOutcomeUnknown)
	}
	return nil
}
