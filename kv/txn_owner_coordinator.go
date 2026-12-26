package kv

import (
	"context"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
)

var ErrTxnOwnerInactive = errors.New("cross-shard transaction owners are not enabled for all participants")

// RequiresTxnOwners reports the directory's durable mode, including before
// a new configuration has been certified. Never fall back while enrolling.
func (g *ShardGroup) RequiresTxnOwners() bool {
	if g == nil {
		return false
	}
	gate, ok := g.Engine.(interface{ RequiresTxnOwners() bool })
	return ok && gate.RequiresTxnOwners()
}

func (c *ShardedCoordinator) prepareRequests(ctx context.Context, plan *multiShardTxn, reads map[uint64][][]byte) (map[uint64]*pb.Request, error) {
	metas, err := c.prepareEvidenceMetas(ctx, plan.primaryKey, plan.commitTS, plan.gids)
	if err != nil {
		return nil, err
	}
	requests := make(map[uint64]*pb.Request, len(plan.gids))
	enabled := 0
	for _, id := range plan.gids {
		if c.groups[id].RequiresTxnOwners() {
			enabled++
		}
		requests[id] = &pb.Request{
			IsTxn: true, Phase: pb.Phase_PREPARE, Ts: plan.startTS,
			Mutations: append([]*pb.Mutation{metas[id]}, plan.grouped[id]...),
			ReadKeys:  reads[id], ObservedRouteVersion: plan.observedRouteVersion,
			WriteFenceBypassKeys: plan.bypassKeysByGroup[id],
		}
	}
	if enabled == 0 {
		return requests, nil
	}
	if enabled != len(plan.gids) {
		return nil, errors.WithStack(ErrTxnOwnerInactive)
	}
	if err := plan.claimPrimaryFirst(requests); err != nil {
		return nil, err
	}
	return requests, nil
}

// The legacy decision key stays a single slot. Only its owner may issue
// requests on any secondary, even when that group sorts before the primary.
func (p *multiShardTxn) claimPrimaryFirst(reqs map[uint64]*pb.Request) error {
	primary, ok := primaryGroupIDForKey(p.primaryKey, p.grouped, p.gids)
	if !ok || len(reqs) != len(p.gids) {
		return errors.WithStack(ErrInvalidRequest)
	}
	owner, err := bindTxnOwner(reqs, primary)
	if err != nil {
		return err
	}
	order := make([]uint64, 1, len(p.gids))
	order[0] = primary
	for _, gid := range p.gids {
		if gid != primary {
			order = append(order, gid)
		}
	}
	p.owner, p.gids = owner, order
	return nil
}

func (p *multiShardTxn) primaryGroup() (uint64, bool) {
	if p.owner != (txnOwner{}) {
		return p.gids[0], true
	}
	return primaryGroupIDForKey(p.primaryKey, p.grouped, p.gids)
}

func (p *multiShardTxn) terminalMeta(timestamp uint64) *pb.Mutation {
	return &pb.Mutation{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{
		PrimaryKey: p.primaryKey, CommitTS: timestamp, Owner: p.owner,
	})}
}

// abortOwnedTxn requires a confirmed rollback of the primary before it
// sends any secondary ABORT. A lost reply or a concurrent commit leaves
// the remaining intents for resolution from the primary's decision.
func (c *ShardedCoordinator) abortOwnedTxn(ctx context.Context, p *multiShardTxn, prepared []preparedGroup, abortTS uint64) bool {
	if len(prepared) == 0 {
		return true
	}
	if abortTS <= p.startTS || prepared[0].gid != p.gids[0] {
		return false
	}
	meta := p.terminalMeta(abortTS)
	if !c.abortPreparedGroup(ctx, p.startTS, p.primaryKey, abortTS, meta, prepared[0]) {
		return false
	}
	clean := true
	for _, pg := range prepared[1:] {
		if !c.abortPreparedGroup(ctx, p.startTS, p.primaryKey, abortTS, meta, pg) {
			clean = false
		}
	}
	return clean
}

func (p *multiShardTxn) unresolvedError(err error, unresolved bool) error {
	if unresolved && p.owner != (txnOwner{}) {
		return errors.Join(ErrTransactionOutcomeUnknown, err)
	}
	return errors.WithStack(err)
}

// The per-group Abort API has no cross-group decision proof. It can
// only request the primary rollback. Convert before choosing a leader:
// a follower otherwise forwards the original phase unchanged.
func abortOwnedPrimary(ctx context.Context, tx Transactional, reqs []*pb.Request) (*TransactionResponse, error) {
	if len(reqs) != 1 {
		return nil, errors.WithStack(ErrTxnInvalidMeta)
	}
	abort := abortRequestFor(reqs[0])
	if abort == nil {
		return nil, errors.WithStack(ErrTxnInvalidMeta)
	}
	return submitTxnPhase(ctx, tx, abort)
}

// Only a positive Raft index acknowledges an owned phase. In particular,
// an empty primary reply cannot authorize a secondary PREPARE or ABORT.
// Legacy providers keep their historical response convention.
func submitTxnPhase(ctx context.Context, tx Transactional, req *pb.Request) (*TransactionResponse, error) {
	response, err := tx.Commit(ctx, []*pb.Request{req})
	if err == nil && HasTxnOwnerMeta(req) && (response == nil || response.CommitIndex == 0) {
		return nil, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	return response, errors.WithStack(err)
}
