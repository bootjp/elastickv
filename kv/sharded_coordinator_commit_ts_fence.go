package kv

import (
	"context"
	"log/slog"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// rawFenceRetryAttempts bounds how often a fenced raw write is re-dispatched
// with a fresh timestamp. A fence rejection means another entry with a later
// timestamp applied first; the fresh timestamp is above it unless that race
// repeats.
const rawFenceRetryAttempts = 3

type rawDispatchShape struct {
	retried      bool
	groupCount   int
	requestCount int
}

func (s rawDispatchShape) singleRequest() bool {
	return s.groupCount == 1 && s.requestCount == 1
}

// WithCommitTSFenceActivation makes this coordinator, while it leads a group,
// propose the raw and PREPARE apply-order fence activation for that group
// until the activation has applied (--commitTSFence). Enable it only once
// every node runs a binary that understands the activation entry.
func (c *ShardedCoordinator) WithCommitTSFenceActivation() *ShardedCoordinator {
	if c != nil {
		c.commitTSFenceActivation = originalCommitTSFenceVersion
	}
	return c
}

// WithPrefixCommitTSFenceActivation selects the version that also fences
// prefix deletion. Enable it only after upgrading all replicas and learners.
func (c *ShardedCoordinator) WithPrefixCommitTSFenceActivation() *ShardedCoordinator {
	if c != nil {
		c.commitTSFenceActivation = prefixCommitTSFenceVersion
	}
	return c
}

// WithCommitTSFenceActivationReady delays proposals until the process has
// loaded its protected catalog and all groups have reached DataReady.
func (c *ShardedCoordinator) WithCommitTSFenceActivationReady(ready func() bool) *ShardedCoordinator {
	if c != nil {
		c.commitTSFenceActivationReady = ready
	}
	return c
}

// activateCommitTSFencesAsync runs one activation pass in the background so
// a stalled group cannot delay the HLC lease renewal that shares the tick.
// At most one pass runs at a time. It returns a channel closed when the pass
// it started finishes, or nil when it started none; the caller must wait on
// it before the group stores the pass reads can be closed.
func (c *ShardedCoordinator) activateCommitTSFencesAsync(ctx context.Context) <-chan struct{} {
	if c == nil || c.commitTSFenceActivation == 0 || (c.commitTSFenceActivationReady != nil && !c.commitTSFenceActivationReady()) {
		return nil
	}
	if !c.commitTSFenceActivationInFlight.CompareAndSwap(false, true) {
		return nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer c.commitTSFenceActivationInFlight.Store(false)
		c.activateCommitTSFences(ctx)
	}()
	return done
}

// activateCommitTSFences proposes the activation on every group this node
// leads whose store has not applied it yet. A group whose store shows the
// marker is remembered and not read again. A cancelled pass stops before the
// next group.
func (c *ShardedCoordinator) activateCommitTSFences(ctx context.Context) {
	if c.commitTSFenceActivationReady != nil && !c.commitTSFenceActivationReady() {
		return
	}
	for gid, group := range c.groups {
		if ctx.Err() != nil {
			return
		}
		if c.commitTSFenceActivationReady != nil && !c.commitTSFenceActivationReady() {
			return
		}
		c.activateCommitTSFenceForGroup(ctx, gid, group)
	}
}

func (c *ShardedCoordinator) activateCommitTSFenceForGroup(ctx context.Context, gid uint64, group *ShardGroup) {
	cached, _ := c.commitTSFenceActiveGroups.Load(gid)
	if version, ok := cached.(uint32); ok && version >= c.commitTSFenceActivation {
		return
	}
	if group == nil || group.Engine == nil || group.Store == nil || group.Engine.State() != raftengine.StateLeader {
		return
	}
	version, err := readCommitTSFenceVersion(ctx, group.Store)
	if err != nil {
		c.logger().WarnContext(ctx, "commit-ts fence activation: read marker", slog.Uint64("group_id", gid), slog.Any("err", err))
		return
	}
	if version >= c.commitTSFenceActivation {
		c.commitTSFenceActiveGroups.Store(gid, version)
		return
	}
	payload := c.commitTSFencePayload()
	pctx, cancel := context.WithTimeout(ctx, hlcRenewalProposalTimeout)
	// The wrap-aware proposer chain, as for HLC lease entries, so the
	// entry follows the group's Raft envelope cutover.
	_, err = admittedOperation(pctx, c.operationAdmission, gid, AdmissionMaintenance, func(owned context.Context) (*raftengine.ProposalResult, error) {
		return group.Proposer().Propose(owned, payload)
	})
	cancel()
	if err != nil {
		c.logger().WarnContext(ctx, "commit-ts fence activation: propose", slog.Uint64("group_id", gid), slog.Any("err", err))
	}
}

// retryableRawFenceConflict reports whether a raw dispatch that failed with
// err can be re-dispatched with a fresh timestamp. Only a write conflict
// qualifies (a fenced raw entry, or one below a newer version, which is the
// same reordering seen per key); nothing of a rejected raw entry applied,
// and a raw write carries no read set. A dispatch with multiple requests
// is not retried, even if they reached one group, because another request
// may have applied. A route
// write-timestamp floor rejection also reads as a write conflict; it keeps
// its own contract (the caller sees it) and is not retried here.
func (c *ShardedCoordinator) retryableRawFenceConflict(reqs *OperationGroup[OP], shape rawDispatchShape, err error) bool {
	return isolatedMutationFailure(err) && errors.Is(err, store.ErrWriteConflict) &&
		!errors.Is(err, ErrTransactionOutcomeUnknown) &&
		!errors.Is(err, ErrRouteWriteTimestampTooLow) &&
		shape.singleRequest() && c.canRetryRawVersionGC(reqs)
}

// dispatchRawWithFenceRetry dispatches a raw request, and re-dispatches it
// with a fresh timestamp when the apply rejected it as out of timestamp
// order (retryableRawFenceConflict).
func (c *ShardedCoordinator) dispatchRawWithFenceRetry(ctx context.Context, reqs *OperationGroup[OP]) (*CoordinateResponse, rawDispatchShape, error) {
	var (
		resp  *CoordinateResponse
		shape rawDispatchShape
		err   error
	)
	for attempt := 0; attempt <= rawFenceRetryAttempts; attempt++ {
		var handled bool
		resp, handled, err = c.dispatchBeforeShardRouting(ctx, reqs)
		shape = rawPointAdmissionShape(reqs, err)
		if !handled {
			resp, shape, err = c.dispatchNonTxn(ctx, reqs)
		}
		shape.retried = attempt > 0
		if err == nil || !c.retryableRawFenceConflict(reqs, shape, err) {
			return resp, shape, err
		}
	}
	return resp, shape, err
}

func (c *ShardedCoordinator) retryableRawVersionGCFailure(reqs *OperationGroup[OP], shape rawDispatchShape, err error, attempt int) bool {
	return attempt < composed1RetryAttempts && c.engine != nil && isolatedMutationFailure(err) && errors.Is(err, ErrComposed1VersionGCd) && shape.singleRequest() && c.canRetryRawVersionGC(reqs)
}

func (c *ShardedCoordinator) commitTSFencePayload() []byte {
	if c.commitTSFenceActivation == prefixCommitTSFenceVersion {
		return EncodePrefixCommitTSFenceActivation()
	}
	return EncodeCommitTSFenceActivation()
}
