package kv

import (
	"context"
	"crypto/sha256"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// casPrecheckMismatch is issued only before this standalone CAS is submitted.
// It is deliberately not an indexed apply rejection or a generic 1PC conflict.
type casPrecheckMismatch struct{}

type casPrecheckedContextKey struct{}

func (*casPrecheckMismatch) Error() string { return ErrCASMismatch.Error() }
func (*casPrecheckMismatch) Unwrap() error { return ErrCASMismatch }

// IsCertifiedCASPrecheckMismatch recognizes an isolated pre-submission verdict.
func IsCertifiedCASPrecheckMismatch(err error) bool {
	var proof *casPrecheckMismatch
	return isolatedMutationFailure(err) && errors.As(err, &proof)
}

func (p *LeaderProxy) precheckLocalCAS(ctx context.Context, reqs []*pb.Request, cas bool) (context.Context, func(), error) {
	if !cas || p.tm.versionCASPrecheck == nil {
		return ctx, nil, nil
	}
	if !unstampedCASPrecheckEligible(reqs) {
		return ctx, nil, nil
	}
	return p.tm.beginAdaptiveCAS(ctx, reqs[0])
}

func unstampedCASPrecheckEligible(reqs []*pb.Request) bool {
	_, err := ForwardCASMutation(reqs)
	return err == nil && len(reqs[0].GetWriteFenceBypassKeys()) == 0
}

func (t *TransactionManager) beginAdaptiveCAS(ctx context.Context, req *pb.Request) (context.Context, func(), error) {
	if ctx.Value(casPrecheckedContextKey{}) != nil || t.versionCASPrecheck == nil {
		return ctx, nil, nil
	}
	check := func() bool { return t.versionCASPrecheck(ctx, req) }
	var release func()
	if t.versionCASProposals != nil {
		var err error
		release, err = t.versionCASProposals.acquire(ctx, t.closeCh, sha256.Sum256(req.Mutations[1].Key), check)
		if err != nil {
			return nil, nil, err
		}
	} else if check() {
		return nil, nil, &casPrecheckMismatch{}
	}
	return context.WithValue(ctx, casPrecheckedContextKey{}, true), release, nil
}

// WithAdaptiveVersionCASPrecheck is startup wiring for local and forwarded CAS.
// Omitting it retains the apply-only path for diagnostics and custom stores.
func (c *ShardedCoordinator) WithAdaptiveVersionCASPrecheck(tracker *ActiveTimestampTracker) *ShardedCoordinator {
	if _, ok := c.store.(*ShardStore); !ok {
		return c
	}
	for _, group := range c.groups {
		manager := group.localGroupTransactionManager(group.Txn)
		if manager != nil && manager.versionCASAdmission != nil {
			manager.versionCASProposals = newCASProposalGate(maxCASAdmissionAttempts)
			manager.versionCASPrecheck = func(ctx context.Context, req *pb.Request) bool {
				return c.adaptiveVersionCASMismatch(ctx, group, req, tracker)
			}
		}
	}
	return c
}

func (c *ShardedCoordinator) adaptiveVersionCASMismatch(ctx context.Context, group *ShardGroup, req *pb.Request, tracker *ActiveTimestampTracker) bool {
	mut, _, valid := casRequestMutation([]*pb.Request{req})
	if !valid || group == nil || group.Store == nil || group.versionReadAdmission == nil {
		return false
	}
	shards, ok := c.store.(*ShardStore)
	if !ok || shards.groups[req.GetVersionCasGroupId()] != group {
		return false
	}
	// A published local head is only a hint. In particular a lagging head must
	// never reject a token which the subsequent ReadIndex fence makes visible.
	head, err := store.GetVersionAt(ctx, group.Store, mut.Key, max(group.Store.LastCommitTS(), 1))
	if !casPrecheckDiffers(head, mut.ExpectedCommitTs, err) {
		return false
	}
	reader := NewReadRequest(ctx, c, c.store, tracker)
	defer reader.Close()
	ctx = reader.Context()
	snapshot, err := reader.LatestTargets(ctx, "CAS adaptive precheck", []ReadFenceTarget{{GroupID: req.GetVersionCasGroupId(), Key: mut.Key}})
	if err != nil {
		return false
	}
	head, err = c.readCASPrecheckHead(ctx, reader, snapshot, group, req, mut.Key)
	return casPrecheckDiffers(head, mut.ExpectedCommitTs, err)
}

func casPrecheckDiffers(head store.VersionedValue, expected uint64, err error) bool {
	return (isolatedMutationFailure(err) && errors.Is(err, store.ErrKeyNotFound)) || (err == nil && head.TS != expected)
}

func (c *ShardedCoordinator) readCASPrecheckHead(ctx context.Context, reader *ReadRequest, snapshot ReadSnapshot, group *ShardGroup, req *pb.Request, key []byte) (store.VersionedValue, error) {
	return withReadSnapshot(reader, ctx, snapshot, func() error {
		return reader.validateGroupScope(snapshot, req.GetVersionCasGroupId(), key)
	}, func(ts uint64) (store.VersionedValue, error) {
		shards, ok := c.store.(*ShardStore)
		if !ok {
			return store.VersionedValue{}, store.ErrNotSupported
		}
		route, version, ok := shards.versionReadRoute(key, req.GetVersionCasGroupId())
		if !ok || version < req.GetObservedRouteVersion() {
			return store.VersionedValue{}, store.ErrNotSupported
		}
		// Do not invoke the ordinary read's lock resolver. A lock or an unreadable
		// lock leaves priority and the definitive outcome to the existing FSM.
		if _, locked, err := loadTxnLockAt(ctx, group, key, ts); err != nil || locked {
			return store.VersionedValue{}, ErrTxnLocked
		}
		return readVersionOnInitialRoute(ctx, group, route, key, ts)
	})
}
