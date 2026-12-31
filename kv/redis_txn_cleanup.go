package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"hash"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

const raftEncodeRedisTxnCleanup byte = 0x57
const MaxRedisTxnCleanupBatch = 16
const MaxRedisTxnCleanupKeyBytes = 4096

var ErrRedisTxnCleanupRejected = errors.New("Redis transaction cleanup evidence or admission rejected")

type redisTxnCleanupStore interface {
	store.RaftEntryApplier
	ExactTxnCleanupRecord(context.Context, []byte) ([]byte, uint64, error)
}

type redisTxnCleanupCommand struct {
	Configuration uint64
	Predecessor   uint64
	CommitTS      uint64
	Plan          []byte // deterministic protobuf; excludes any intent payload
}

func redisTxnCleanupFamily(key []byte) bool {
	return len(key) <= MaxRedisTxnCleanupKeyBytes &&
		(bytes.HasPrefix(key, []byte("!redis|")) || bytes.HasPrefix(key, []byte("!lst|")))
}

func validRedisTxnCleanupScope(scope *pb.RedisTxnCleanupScope) bool {
	legacy := scope.GetLegacyPrefix()
	return len(scope.GetProtectedPrefix()) <= MaxRedisTxnCleanupKeyBytes &&
		len(legacy) <= MaxRedisTxnCleanupKeyBytes &&
		(len(legacy) == 0 || (legacy[0] != '!' && legacy[0] != '_'))
}

func redisTxnCleanupProtected(key []byte, scope *pb.RedisTxnCleanupScope) bool {
	prefix := scope.GetProtectedPrefix()
	return len(prefix) != 0 && bytes.Contains(key, prefix)
}

func redisTxnCleanupTarget(key []byte, scope *pb.RedisTxnCleanupScope) bool {
	return !redisTxnCleanupProtected(key, scope) &&
		(redisTxnCleanupFamily(key) || redisTxnCleanupLegacyTarget(key, scope.GetLegacyPrefix()))
}

func redisTxnCleanupLegacyTarget(key, prefix []byte) bool {
	return len(prefix) != 0 && len(key) <= MaxRedisTxnCleanupKeyBytes && bytes.HasPrefix(key, prefix)
}

func validateRedisTxnCleanupKeys(keys [][]byte, scope *pb.RedisTxnCleanupScope) error {
	if len(keys) == 0 || len(keys) > MaxRedisTxnCleanupBatch || !validRedisTxnCleanupScope(scope) {
		return errors.WithStack(ErrRedisTxnCleanupRejected)
	}
	seen := make(map[string]bool, len(keys))
	for _, key := range keys {
		if !redisTxnCleanupTarget(key, scope) || seen[string(key)] {
			return errors.WithStack(ErrRedisTxnCleanupRejected)
		}
		seen[string(key)] = true
	}
	return nil
}

type cleanupRecord struct {
	value   []byte
	version uint64
}

func readCleanupRecord(ctx context.Context, st redisTxnCleanupStore, key []byte) (cleanupRecord, error) {
	value, version, err := st.ExactTxnCleanupRecord(ctx, key)
	return cleanupRecord{value: value, version: version}, errors.WithStack(err)
}

func (r cleanupRecord) digest(h hash.Hash) {
	var word [8]byte
	binary.BigEndian.PutUint64(word[:], r.version)
	_, _ = h.Write(word[:])
	binary.BigEndian.PutUint64(word[:], uint64(len(r.value)))
	_, _ = h.Write(word[:])
	_, _ = h.Write(r.value)
}

func inspectRedisTxnCleanupCandidate(ctx context.Context, st redisTxnCleanupStore, through uint64, key []byte, scope *pb.RedisTxnCleanupScope, checkExpiry bool) (*pb.RedisTxnCleanupCandidate, error) {
	pair, lock, err := readRedisTxnCleanupPair(ctx, st, through, key, checkExpiry)
	if err != nil {
		return nil, err
	}
	if redisTxnCleanupProtected(lock.PrimaryKey, scope) {
		return nil, errors.WithStack(ErrRedisTxnCleanupRejected)
	}
	commit, err := readCleanupRecord(ctx, st, txnCommitKey(lock.PrimaryKey, lock.StartTS))
	if err != nil {
		return nil, err
	}
	rollback, err := readCleanupRecord(ctx, st, txnRollbackKey(lock.PrimaryKey, lock.StartTS))
	if err != nil {
		return nil, err
	}
	if !validRedisTxnCleanupDecision(lock.StartTS, through, commit, rollback) {
		return nil, errors.WithStack(ErrRedisTxnCleanupRejected)
	}
	digest := sha256.New()
	for _, row := range []cleanupRecord{pair[0], pair[1], commit, rollback} {
		row.digest(digest)
	}
	return &pb.RedisTxnCleanupCandidate{
		Key: bytes.Clone(key), EvidenceSha256: digest.Sum(nil), StartTs: lock.StartTS,
		Committed: commit.version != 0, RolledBack: rollback.version != 0,
	}, nil
}

func readRedisTxnCleanupPair(ctx context.Context, st redisTxnCleanupStore, through uint64, key []byte, checkExpiry bool) ([2]cleanupRecord, txnLock, error) {
	var pair [2]cleanupRecord
	for i, recordKey := range [][]byte{txnLockKey(key), txnIntentKey(key)} {
		row, err := readCleanupRecord(ctx, st, recordKey)
		if err != nil {
			return pair, txnLock{}, err
		}
		pair[i] = row
	}
	lock, err := decodeTxnLock(pair[0].value)
	if err != nil || !validRedisTxnCleanupLock(lock, through, checkExpiry) {
		return pair, txnLock{}, errors.WithStack(ErrRedisTxnCleanupRejected)
	}
	intent, err := decodeTxnIntent(pair[1].value)
	if err != nil || intent.StartTS != lock.StartTS || intent.Op > txnIntentOpDel || max(pair[0].version, pair[1].version) > through {
		return pair, txnLock{}, errors.WithStack(ErrRedisTxnCleanupRejected)
	}
	// Legacy PREPARE persists the lease deadline from each replica's local
	// wall clock. The leader checks expiry before proposing; replicate a
	// digest of the invariant lock fields so followers apply the same verdict.
	canonicalLock := lock
	canonicalLock.TTLExpireAt = 0
	pair[0].value = encodeTxnLock(canonicalLock)
	return pair, lock, nil
}

func validRedisTxnCleanupLock(lock txnLock, through uint64, checkExpiry bool) bool {
	// This maintenance path only discards orphaned legacy artifacts.
	// A committed V2 intent must be applied via its owner-aware resolver.
	return lock.Owner == (txnOwner{}) && lock.StartTS != 0 && lock.StartTS <= through && redisTxnCleanupFamily(lock.PrimaryKey) &&
		(!checkExpiry || (lock.TTLExpireAt != 0 && lock.TTLExpireAt <= through))
}

func validRedisTxnCleanupDecision(start, through uint64, commit, rollback cleanupRecord) bool {
	if newest := max(commit.version, rollback.version); newest == 0 || newest > through {
		return false
	}
	if commit.version != 0 {
		ts, err := decodeTxnCommitRecord(commit.value)
		if err != nil || len(commit.value) != 9 || ts <= start || ts > through {
			return false
		}
	}
	return rollback.version == 0 || bytes.Equal(rollback.value, encodeTxnRollbackRecord())
}

func inspectRedisTxnCleanup(ctx context.Context, st redisTxnCleanupStore, group, through uint64, keys [][]byte, scope *pb.RedisTxnCleanupScope) (*pb.RedisTxnCleanupPlan, error) {
	return collectRedisTxnCleanup(ctx, st, group, through, keys, scope, true)
}

func collectRedisTxnCleanup(ctx context.Context, st redisTxnCleanupStore, group, through uint64, keys [][]byte, scope *pb.RedisTxnCleanupScope, checkExpiry bool) (*pb.RedisTxnCleanupPlan, error) {
	if group == 0 || through == 0 {
		return nil, errors.WithStack(ErrRedisTxnCleanupRejected)
	}
	if err := validateRedisTxnCleanupKeys(keys, scope); err != nil {
		return nil, err
	}
	plan := &pb.RedisTxnCleanupPlan{GroupId: group, Through: through, Scope: scope}
	for _, key := range keys {
		candidate, err := inspectRedisTxnCleanupCandidate(ctx, st, through, key, scope, checkExpiry)
		if err != nil {
			return nil, err
		}
		plan.Candidates = append(plan.Candidates, candidate)
	}
	return plan, nil
}

func checkedRedisTxnCleanup(ctx context.Context, st redisTxnCleanupStore, group uint64, plan *pb.RedisTxnCleanupPlan, checkExpiry bool) ([]*store.KVPairMutation, error) {
	if plan.GetGroupId() != group || len(plan.GetCandidates()) > MaxRedisTxnCleanupBatch {
		return nil, errors.WithStack(ErrRedisTxnCleanupRejected)
	}
	keys := make([][]byte, 0, len(plan.GetCandidates()))
	for _, candidate := range plan.GetCandidates() {
		keys = append(keys, candidate.GetKey())
	}
	observed, err := collectRedisTxnCleanup(ctx, st, group, plan.GetThrough(), keys, plan.GetScope(), checkExpiry)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(plan, observed) {
		return nil, errors.WithStack(ErrRedisTxnCleanupRejected)
	}
	mutations := make([]*store.KVPairMutation, 0, len(keys)*txnAbortStoreMutationFactor)
	for _, key := range keys {
		mutations = append(mutations, txnCleanupMutationsForKeys(txnLockKey(key), txnIntentKey(key))...)
	}
	return mutations, nil
}

func (f *kvFSM) applyRedisTxnCleanup(ctx context.Context, body []byte) any {
	var cmd redisTxnCleanupCommand
	var plan pb.RedisTxnCleanupPlan
	if len(body) > maxRedisFenceGCWireBytes || json.Unmarshal(body, &cmd) != nil || proto.Unmarshal(cmd.Plan, &plan) != nil {
		return haltErr(errors.Wrap(ErrRedisTxnCleanupRejected, "decode Redis transaction cleanup entry"))
	}
	st, ok := f.store.(redisTxnCleanupStore)
	if !ok || !f.redisTxnCleanupBoundaryMatches(cmd) {
		return errors.WithStack(ErrRedisTxnCleanupRejected)
	}
	err := st.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(tx context.Context) error {
		return f.stageRedisTxnCleanup(tx, st, &plan, cmd.CommitTS)
	})
	switch {
	case err == nil:
		return len(plan.GetCandidates())
	case errors.Is(err, ErrRedisTxnCleanupRejected), errors.Is(err, ErrRedisFenceGCUnsafe):
		return errors.WithStack(err)
	default:
		return haltErr(errors.Wrap(errors.Mark(err, ErrRaftEntryApply), "apply Redis transaction cleanup"))
	}
}

func (f *kvFSM) redisTxnCleanupBoundaryMatches(cmd redisTxnCleanupCommand) bool {
	return cmd.Configuration != 0 && cmd.Configuration == f.AppliedConfigurationIndex() &&
		cmd.Predecessor != 0 && cmd.Predecessor == f.pendingApplyIdx-1 && cmd.CommitTS > f.store.LastCommitTS()
}

func (f *kvFSM) stageRedisTxnCleanup(ctx context.Context, st redisTxnCleanupStore, plan *pb.RedisTxnCleanupPlan, commitTS uint64) error {
	if err := f.verifyRedisFenceGCAdmission(ctx, false, false); err != nil {
		return err
	}
	journal, err := openReplicatedPinJournal(ctx, f.store)
	if err != nil {
		return err
	}
	if journal.snapshot().Pins.oldest() != 0 {
		return errors.WithStack(ErrRedisTxnCleanupRejected)
	}
	mutations, err := checkedRedisTxnCleanup(ctx, st, f.shardGroupID, plan, false)
	if err != nil {
		return err
	}
	return errors.WithStack(f.store.ApplyMutationsRaftAt(ctx, mutations, nil, commitTS-1, commitTS, f.pendingApplyIdx))
}

func (m *LegacyRedisFenceMaintenance) InspectRedisTxnCleanup(ctx context.Context, keys [][]byte, scope *pb.RedisTxnCleanupScope) (*pb.RedisTxnCleanupPlan, error) {
	view, err := m.settledLeader(ctx)
	if err != nil {
		return nil, err
	}
	st, ok := m.store.(redisTxnCleanupStore)
	if !ok {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	if err := m.verifyOwnership(ctx); err != nil {
		return nil, err
	}
	plan, err := inspectRedisTxnCleanup(ctx, st, m.GroupID(), m.store.MinRetainedTS(), keys, scope)
	after := m.group.Engine.Status()
	if !legacyRedisFenceProtectionReady(view, after) || view.AppliedIndex != after.AppliedIndex {
		return nil, errors.WithStack(ErrRedisTxnCleanupRejected)
	}
	return plan, err
}

func (m *LegacyRedisFenceMaintenance) ApplyRedisTxnCleanup(ctx context.Context, coord Coordinator, plan *pb.RedisTxnCleanupPlan) (uint32, error) {
	view, err := m.settledLeader(ctx)
	if err != nil {
		return 0, err
	}
	st, ok := m.store.(redisTxnCleanupStore)
	if !ok || coord == nil {
		return 0, errors.WithStack(store.ErrNotSupported)
	}
	if plan.GetThrough() > m.store.MinRetainedTS() || m.fsm.readTracker.OldestBackupForGroup(m.GroupID()) != 0 {
		return 0, errors.WithStack(ErrRedisTxnCleanupRejected)
	}
	if err := m.verifyOwnership(ctx); err != nil {
		return 0, err
	}
	if _, err := checkedRedisTxnCleanup(ctx, st, m.GroupID(), plan, true); err != nil {
		return 0, err
	}
	return m.proposeRedisTxnCleanup(ctx, coord, view, plan)
}

func (m *LegacyRedisFenceMaintenance) proposeRedisTxnCleanup(ctx context.Context, coord Coordinator, view raftengine.Status, plan *pb.RedisTxnCleanupPlan) (uint32, error) {
	proposer, ok := m.group.Proposer().(raftengine.TermFencedProposer)
	if !ok {
		return 0, errors.WithStack(store.ErrNotSupported)
	}
	config, ts, err := m.authorizeRedisTxnCleanup(ctx, coord, view)
	if err != nil {
		return 0, err
	}
	body, err := marshalRedisTxnCleanup(plan, config, view.AppliedIndex, ts)
	if err != nil {
		return 0, err
	}
	result, err := proposer.ProposeIfTerm(raftengine.WithProposalConfigurationFence(ctx, config), view.Term, body)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	return redisTxnCleanupResult(result)
}

func (m *LegacyRedisFenceMaintenance) authorizeRedisTxnCleanup(ctx context.Context, coord Coordinator, view raftengine.Status) (uint64, uint64, error) {
	capabilities, ok := m.group.Engine.(interface {
		VerifyRedisTxnCleanup(context.Context, uint64) (uint64, error)
	})
	if !ok {
		return 0, 0, errors.WithStack(store.ErrNotSupported)
	}
	config, err := capabilities.VerifyRedisTxnCleanup(ctx, view.Term)
	if err != nil {
		return 0, 0, errors.WithStack(err)
	}
	ts, err := NextTimestampAfterThrough(ctx, coord, m.group.Store.LastCommitTS(), "allocate Redis transaction cleanup timestamp")
	if err != nil {
		return 0, 0, err
	}
	after := m.group.Engine.Status()
	if config != view.ConfigurationIndex || !legacyRedisFenceProtectionReady(view, after) ||
		view.AppliedIndex != after.AppliedIndex || ts <= m.group.Store.LastCommitTS() {
		return 0, 0, errors.WithStack(ErrRedisTxnCleanupRejected)
	}
	return config, ts, nil
}

func redisTxnCleanupResult(result *raftengine.ProposalResult) (uint32, error) {
	if result != nil {
		switch value := result.Response.(type) {
		case int:
			if value > 0 && value <= MaxRedisTxnCleanupBatch {
				return uint32(value), nil
			}
		case error:
			return 0, errors.WithStack(value)
		}
	}
	return 0, errors.WithStack(ErrTransactionOutcomeUnknown)
}

func marshalRedisTxnCleanup(plan *pb.RedisTxnCleanupPlan, config, predecessor, ts uint64) ([]byte, error) {
	wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(plan)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	body, err := json.Marshal(redisTxnCleanupCommand{Configuration: config, Predecessor: predecessor, CommitTS: ts, Plan: wire})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return prependByte(raftEncodeRedisTxnCleanup, body), nil
}
