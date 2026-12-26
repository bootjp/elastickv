package kv

import (
	"context"
	"crypto/sha256"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/s3keys"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

// onePhaseReq builds a single-shard (Phase_NONE) transactional request whose
// meta carries commitTS and, when non-zero, prevCommitTS — the option-2
// idempotency dedup probe key. The mutation set is a single PUT of key=value,
// mirroring the failed attempt's reused write set on a retry.
func onePhaseReq(startTS, commitTS, prevCommitTS uint64, key, value []byte) *pb.Request {
	identity := sha256.Sum256(append(append([]byte(nil), key...), value...))
	return &pb.Request{
		IsTxn: true,
		Phase: pb.Phase_NONE,
		Ts:    startTS,
		Mutations: []*pb.Mutation{
			{Op: pb.Op_PUT, Key: []byte(txnMetaPrefix), Value: EncodeTxnMeta(TxnMeta{
				PrimaryKey:   key,
				CommitTS:     commitTS,
				PrevCommitTS: prevCommitTS,
				AttemptID:    identity[:16],
			})},
			{Op: pb.Op_PUT, Key: key, Value: value},
		},
	}
}

// TestOnePhaseDedup_NoOpsWhenPriorAttemptLanded is the core option-2 case:
// the first attempt committed at T1 (its raft entry survived the churn that
// returned an ambiguous error), then the adapter retried with the SAME write
// set under a fresh commit_ts T2 and prev_commit_ts=T1. The FSM probe finds
// the prior version at exactly T1 and no-ops the whole apply, so no second
// version is written at T2 — preventing the duplicate. This runs at the
// retry entry's deterministic apply point, so every node computes the same
// no-op decision.
func TestOnePhaseDedup_NoOpsWhenPriorAttemptLanded(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	key := []byte("list-item")

	// Attempt 1 lands at commit_ts 20.
	require.NoError(t, applyFSMRequest(t, fsm, onePhaseReq(10, 20, 0, key, []byte("v"))))
	landed, err := st.CommittedVersionAt(ctx, key, 20)
	require.NoError(t, err)
	require.True(t, landed)

	// Retry: reused write set, fresh commit_ts 40, prev_commit_ts=20.
	require.NoError(t, applyFSMRequest(t, fsm, onePhaseReq(30, 40, 20, key, []byte("v"))))

	// The retry must be a no-op: no version at 40, and the newest version is
	// still the one from attempt 1 at 20.
	at40, err := st.CommittedVersionAt(ctx, key, 40)
	require.NoError(t, err)
	require.False(t, at40, "retry must not write a second version at the fresh commit_ts")

	latest, exists, err := st.LatestCommitTS(ctx, key)
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, uint64(20), latest, "newest version must remain attempt 1's at 20")
}

func TestOnePhaseDedup_NoOpsAfterAmbiguousNoOpRetry(t *testing.T) {
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	key := []byte("list-item")
	for _, req := range []*pb.Request{
		onePhaseReq(10, 20, 0, key, []byte("v")),
		onePhaseReq(10, 40, 20, key, []byte("v")),
		// The second entry returned an ambiguous result after no-op apply.
		// Its timestamp has no receipt version, but the first one does.
		onePhaseReq(10, 60, 40, key, []byte("v")),
	} {
		require.NoError(t, applyFSMRequest(t, fsm, req))
	}
	for _, ts := range []uint64{40, 60} {
		landed, err := st.CommittedVersionAt(t.Context(), key, ts)
		require.NoError(t, err)
		require.False(t, landed)
	}
}

func TestOnePhaseDedupLegacyV2RetryAppliesWhenPriorMissing(t *testing.T) {
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	key := []byte("legacy-retry")
	req := onePhaseReq(10, 40, 20, key, []byte("v"))
	meta, err := DecodeTxnMeta(req.Mutations[0].Value)
	require.NoError(t, err)
	meta.AttemptID = nil
	req.Mutations[0].Value = EncodeTxnMeta(meta)
	require.NoError(t, applyFSMRequest(t, fsm, req))
	landed, err := st.CommittedVersionAt(t.Context(), key, 40)
	require.NoError(t, err)
	require.True(t, landed)
}

func TestOnePhaseReceiptSupersededByNewerWriteReturnsUnknown(t *testing.T) {
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	key := []byte("same-primary")
	require.NoError(t, applyFSMRequest(t, fsm, onePhaseReq(10, 20, 0, key, []byte("old"))))
	require.NoError(t, applyFSMRequest(t, fsm, onePhaseReq(30, 40, 0, key, []byte("new"))))
	err := applyFSMRequest(t, fsm, onePhaseReq(10, 60, 20, key, []byte("old")))
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	landed, err := st.CommittedVersionAt(t.Context(), key, 60)
	require.NoError(t, err)
	require.False(t, landed)
	value, err := st.GetAt(t.Context(), key, 60)
	require.NoError(t, err)
	require.Equal(t, []byte("new"), value)
}

func TestOnePhaseDedup_DifferentWriteAtPriorTimestampIsNotOurAttempt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	key := store.ListItemKey([]byte("jepsen-list"), 43)
	require.NoError(t, applyFSMRequest(t, fsm, onePhaseReq(10, 20, 0, key, []byte("45"))))

	// A second append allocated the same timestamp, but its first attempt
	// never landed. Its retry must not mistake the first append for itself.
	err := applyFSMRequest(t, fsm, onePhaseReq(10, 40, 20, key, []byte("44")))
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	got, err := st.GetAt(ctx, key, 40)
	require.NoError(t, err)
	require.Equal(t, []byte("45"), got)
}

func TestOnePhaseDedup_IdenticalValueFromDifferentAttemptDoesNotAuthorizeRetry(t *testing.T) {
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	key := []byte("result")
	require.NoError(t, applyFSMRequest(t, fsm, onePhaseReq(10, 20, 0, key, []byte("same"))))
	retry := onePhaseReq(10, 40, 20, key, []byte("same"))
	meta, err := DecodeTxnMeta(retry.Mutations[0].Value)
	require.NoError(t, err)
	meta.AttemptID = []byte("foreign-attempt!")
	retry.Mutations[0].Value = EncodeTxnMeta(meta)
	err = applyFSMRequest(t, fsm, retry)
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	landed, err := st.CommittedVersionAt(t.Context(), key, 40)
	require.NoError(t, err)
	require.False(t, landed)
}

func TestOnePhaseReceiptSurvivesPebbleCompactionAndReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	st, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	key := []byte("result")
	first := onePhaseReq(10, 20, 0, key, []byte("value"))
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	require.NoError(t, applyFSMRequest(t, fsm, first))
	meta, err := DecodeTxnMeta(first.Mutations[0].Value)
	require.NoError(t, err)
	require.NoError(t, st.Compact(t.Context(), 30))
	_, err = st.GetAt(t.Context(), key, 20)
	require.ErrorIs(t, err, store.ErrReadTSCompacted)
	landed, err := TxnAttemptCommitted(t.Context(), st, meta.AttemptID, 20, key)
	require.NoError(t, err)
	require.True(t, landed)
	require.NoError(t, st.Close())
	st, err = store.NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	fsm, ok = NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	require.NoError(t, applyFSMRequest(t, fsm, onePhaseReq(10, 40, 20, key, []byte("value"))))
	landed, err = st.CommittedVersionAt(t.Context(), key, 40)
	require.NoError(t, err)
	require.False(t, landed)
}

func TestOnePhaseDedup_MatchingPutDoesNotProveMissingDelete(t *testing.T) {
	ctx := t.Context()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("same"), 20, 0))
	require.NoError(t, st.PutAt(ctx, []byte("b"), []byte("must survive"), 10, 0))
	retry := onePhaseReq(15, 40, 20, []byte("a"), []byte("same"))
	retry.Mutations = append(retry.Mutations, &pb.Mutation{Op: pb.Op_DEL, Key: []byte("b")})
	err := applyFSMRequest(t, fsm, retry)
	require.ErrorIs(t, err, store.ErrWriteConflict, "a matching PUT cannot certify an absent DEL")
	value, err := st.GetAt(ctx, []byte("b"), 40)
	require.NoError(t, err)
	require.Equal(t, []byte("must survive"), value)
}

func TestOnePhaseDedup_ExactDeleteTombstoneProvesPriorAttempt(t *testing.T) {
	ctx := t.Context()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	require.NoError(t, st.PutAt(ctx, []byte("b"), []byte("old"), 10, 0))
	first := onePhaseReq(15, 20, 0, []byte("a"), []byte("same"))
	first.Mutations = append(first.Mutations, &pb.Mutation{Op: pb.Op_DEL, Key: []byte("b")})
	require.NoError(t, applyFSMRequest(t, fsm, first))
	retry := onePhaseReq(30, 40, 20, []byte("a"), []byte("same"))
	retry.Mutations = append(retry.Mutations, &pb.Mutation{Op: pb.Op_DEL, Key: []byte("b")})
	require.NoError(t, applyFSMRequest(t, fsm, retry))
	landed, err := st.CommittedVersionAt(ctx, []byte("b"), 40)
	require.NoError(t, err)
	require.False(t, landed, "a verified prior delete must not be applied twice")
}

func TestOnePhaseDedup_DifferentScalarWriteAtPriorTimestampIsNotOurAttempt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	key := []byte("jepsen-register")
	require.NoError(t, applyFSMRequest(t, fsm, onePhaseReq(10, 20, 0, key, []byte("45"))))

	err := applyFSMRequest(t, fsm, onePhaseReq(10, 40, 20, key, []byte("44")))
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
	got, err := st.GetAt(ctx, key, 40)
	require.NoError(t, err)
	require.Equal(t, []byte("45"), got)
}

func TestOnePhaseDedup_ListItemRetryWithMatchingValueNoOps(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	key := store.ListItemKey([]byte("jepsen-list"), 43)
	require.NoError(t, applyFSMRequest(t, fsm, onePhaseReq(10, 20, 0, key, []byte("44"))))
	require.NoError(t, applyFSMRequest(t, fsm, onePhaseReq(30, 40, 20, key, []byte("44"))))
	landed, err := st.CommittedVersionAt(ctx, key, 40)
	require.NoError(t, err)
	require.False(t, landed)
}

func TestOnePhaseDedup_NoOpsWhenPriorAttemptLandedAsStagedVersion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	key := []byte("list-item")
	require.NoError(t, st.PutAt(ctx, distribution.MigrationStagedDataKey(9, key), []byte("v"), 20, 0))

	req := onePhaseReq(30, 40, 20, key, []byte("v"))
	meta, err := DecodeTxnMeta(req.Mutations[0].Value)
	require.NoError(t, err)
	receipt, err := TxnAttemptReceiptMutation(meta.AttemptID, key)
	require.NoError(t, err)
	require.NoError(t, st.PutAt(ctx, receipt.Key, receipt.Value, 20, 0))
	req.ReadKeys = [][]byte{distribution.MigrationStagedDataKey(9, key)}
	require.NoError(t, applyFSMRequest(t, fsm, req))

	at40, err := st.CommittedVersionAt(ctx, key, 40)
	require.NoError(t, err)
	require.False(t, at40, "retry must not write a live version when the prior attempt is staged")
	stagedAt20, err := st.CommittedVersionAt(ctx, distribution.MigrationStagedDataKey(9, key), 20)
	require.NoError(t, err)
	require.True(t, stagedAt20)
}

func TestOnePhaseDedup_NoOpsWhenS3AuxiliaryPriorAttemptLandedAsStagedVersion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := store.NewMVCCStore()
	const bucket = "bucket-a"
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	key := s3keys.BucketMetaKey(bucket)
	require.NoError(t, st.PutAt(ctx, distribution.MigrationStagedDataKey(9, key), []byte("v"), 20, 0))

	req := onePhaseReq(30, 40, 20, key, []byte("v"))
	meta, err := DecodeTxnMeta(req.Mutations[0].Value)
	require.NoError(t, err)
	receipt, err := TxnAttemptReceiptMutation(meta.AttemptID, key)
	require.NoError(t, err)
	require.NoError(t, st.PutAt(ctx, receipt.Key, receipt.Value, 20, 0))
	req.ReadKeys = [][]byte{distribution.MigrationStagedDataKey(9, key)}
	require.NoError(t, applyFSMRequest(t, fsm, req))

	at40, err := st.CommittedVersionAt(ctx, key, 40)
	require.NoError(t, err)
	require.False(t, at40, "retry must not write a live S3 auxiliary version when the prior attempt is staged")
	stagedAt20, err := st.CommittedVersionAt(ctx, distribution.MigrationStagedDataKey(9, key), 20)
	require.NoError(t, err)
	require.True(t, stagedAt20)
}

// TestOnePhaseDedup_AppliesWhenPriorAttemptDidNotLand covers the truncated /
// never-applied case: prev_commit_ts is set but no version exists at exactly
// that timestamp (attempt 1's entry lost the log race). The probe misses and
// the retry applies its reused write set at the fresh commit_ts.
func TestOnePhaseDedup_AppliesWhenPriorAttemptDidNotLand(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	key := []byte("list-item")

	// No attempt 1 ever landed; the retry carries prev_commit_ts=20 anyway.
	require.NoError(t, applyFSMRequest(t, fsm, onePhaseReq(30, 40, 20, key, []byte("v"))))

	at40, err := st.CommittedVersionAt(ctx, key, 40)
	require.NoError(t, err)
	require.True(t, at40, "with no prior version at 20, the retry must apply at 40")

	val, err := st.GetAt(ctx, key, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, []byte("v"), val)
}

// TestOnePhaseDedup_FirstAttemptSkipsProbe confirms the probe is inert when
// prev_commit_ts is zero (the first attempt / pre-feature path): the apply
// proceeds exactly as before, leaving the FSM byte-identical to today for
// every non-retry request.
func TestOnePhaseDedup_FirstAttemptSkipsProbe(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	key := []byte("k")
	require.NoError(t, applyFSMRequest(t, fsm, onePhaseReq(10, 20, 0, key, []byte("v"))))

	at20, err := st.CommittedVersionAt(ctx, key, 20)
	require.NoError(t, err)
	require.True(t, at20)
}

// TestOnePhaseDedup_OtherTxnVersionDoesNotMaskRetry closes the M2 open item
// (design doc §M2 "Still open"): exactness must be pinned at the apply layer
// for the OTHER-txn case. The store layer's TestCommittedVersionAt_PebbleStore
// /-_MVCCStore pin (load-bearing exactness suite) already proves that a
// version at T_other ≠ T1 does not satisfy a probe at T1. This test extends
// that pin to the FSM apply path: if a third party committed a version at
// some `T_other ≠ prev_commit_ts` for the SAME primary key, the FSM probe
// at prev_commit_ts must miss and the retry must apply at the fresh
// commit_ts. Without exactness, the probe would alias on T_other and
// incorrectly no-op the retry — silently dropping the user's write.
//
// Scenario:
//  1. Third-party txn writes key=other at T_other=20.
//  2. Adapter's attempt 1 at commit_ts T1=30 returns ambiguous error and
//     was actually truncated (no version at T1).
//  3. Retry arrives at fresh commit_ts T2=40 with prev_commit_ts=T1=30.
//  4. FSM probes CommittedVersionAt(key, 30) → MISS (only T_other=20 exists),
//     falls through to apply, writing key=v at T2=40.
//
// If exactness were broken (probe at 30 returned true because T_other=20
// existed), the retry would no-op and v would be permanently lost.
func TestOnePhaseDedup_OtherTxnVersionDoesNotMaskRetry(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st := store.NewMVCCStore()
	fsm, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)

	key := []byte("list-item")

	// Third party commits an unrelated version at T_other=20.
	require.NoError(t, st.PutAt(ctx, key, []byte("other"), 20, 0))

	// Retry: claims prev_commit_ts=T1=30 (an "attempt 1" that never landed,
	// no version at 30 exists) and fresh commit_ts T2=40. The third-party
	// version at 20 must NOT cause the probe at 30 to hit.
	require.NoError(t, applyFSMRequest(t, fsm, onePhaseReq(35, 40, 30, key, []byte("v"))))

	// FSM apply layer pin: probe MUST miss exact 30, retry MUST apply at 40.
	at30, err := st.CommittedVersionAt(ctx, key, 30)
	require.NoError(t, err)
	require.False(t, at30, "no attempt 1 landed at 30; the third-party version at 20 must not satisfy the exact-30 probe")

	at40, err := st.CommittedVersionAt(ctx, key, 40)
	require.NoError(t, err)
	require.True(t, at40, "with the exact-30 probe missing, the retry must apply at the fresh commit_ts 40")

	// LatestCommitTS reflects T2=40 (the retry's fresh write supersedes both
	// the third-party version at 20 and the never-landed attempt 1 at 30).
	latest, exists, err := st.LatestCommitTS(ctx, key)
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, uint64(40), latest, "newest version must be the retry's fresh apply at 40, not the third-party 20")

	val, err := st.GetAt(ctx, key, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, []byte("v"), val, "retry's write must be readable; exactness loss would have lost it")
}

func TestTxnAttemptReceiptUsesStableCollectionIdentity(t *testing.T) {
	t.Parallel()
	id := []byte("1234567890abcdef")
	key := []byte("list")
	first, err := TxnAttemptReceiptMutation(id, store.ListMetaDeltaKey(key, 10, 0))
	require.NoError(t, err)
	second, err := TxnAttemptReceiptMutation(id, store.ListMetaDeltaKey(key, 20, 0))
	require.NoError(t, err)
	require.Equal(t, first.Key, second.Key)
	first, err = TxnAttemptReceiptMutation(id, store.StreamEntryKey(key, 10, 0))
	require.NoError(t, err)
	second, err = TxnAttemptReceiptMutation(id, store.StreamEntryKey(key, 20, 0))
	require.NoError(t, err)
	require.Equal(t, first.Key, second.Key)
	creation, err := TxnAttemptReceiptMutation(id, append([]byte("!redis|txn-wide-hash|"), key...))
	require.NoError(t, err)
	require.Equal(t, first.Key, creation.Key)
}

func TestTxnAttemptRetryIgnoresForeignReceiptBeforeStart(t *testing.T) {
	t.Parallel()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	key := []byte("key")
	foreign := []byte("foreign-attempt!")
	receipt, err := TxnAttemptReceiptMutation(foreign, key)
	require.NoError(t, err)
	require.NoError(t, st.PutAt(t.Context(), receipt.Key, receipt.Value, 20, 0))
	landed, err := (TxnMeta{AttemptID: []byte("current-attempt!"), PrimaryKey: key}).receiptLatestForRetry(t.Context(), st, 30)
	require.NoError(t, err)
	require.False(t, landed)
	_, err = (TxnMeta{AttemptID: []byte("current-attempt!"), PrimaryKey: key}).receiptLatestForRetry(t.Context(), st, 10)
	require.ErrorIs(t, err, ErrTransactionOutcomeUnknown)
}
