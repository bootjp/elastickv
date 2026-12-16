package adapter

import (
	"context"
	"io"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/redcon"
)

// Apply the first mutation to MVCC before returning its synthetic response.
// Only a subsequent commit timestamp allocation is allowed to fail.
type fencedFloorReuseCoordinator struct {
	*dedupTestCoordinator
	first       *kv.OperationGroup[kv.OP]
	response    error
	allocErr    error
	failedAfter []uint64
}

func (c *fencedFloorReuseCoordinator) Dispatch(ctx context.Context, req *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	resp, err := c.dedupTestCoordinator.Dispatch(ctx, req)
	if err == nil && !isDynamoSnapshotSealRequest(req) && c.first == nil {
		c.first = req
		return nil, c.response
	}
	return resp, err
}

func (c *fencedFloorReuseCoordinator) TimestampAllocator() kv.TimestampAllocator {
	return c
}

func (c *fencedFloorReuseCoordinator) Next(ctx context.Context) (uint64, error) {
	return c.NextAfter(ctx, 0)
}

func (c *fencedFloorReuseCoordinator) NextAfter(_ context.Context, min uint64) (uint64, error) {
	if c.first != nil {
		c.failedAfter = append(c.failedAfter, min)
		return 0, c.allocErr
	}
	c.Clock().Observe(min)
	return c.Clock().NextFenced()
}

func TestFencedFloorRedisPendingOutcome(t *testing.T) {
	key := []byte("list-or-stream")
	values := [][]byte{[]byte("v")}
	for _, op := range []struct {
		name string
		run  func(*testing.T, *RedisServer) error
	}{
		{"EXEC", func(t *testing.T, s *RedisServer) error {
			results, err := s.runTransaction([]redcon.Command{{Args: [][]byte{[]byte(cmdRPush), key, values[0]}}}, t.Context())
			require.Nil(t, results)
			return err
		}},
		{"RPUSH", func(t *testing.T, s *RedisServer) error {
			length, err := s.listRPush(t.Context(), key, values)
			require.Zero(t, length)
			return err
		}},
		{"XADD", func(t *testing.T, s *RedisServer) error {
			id, err := s.xaddTxnWithDedup(t.Context(), key, xaddRequest{id: "*", fields: []string{"f", "v"}, maxLen: -1})
			require.Empty(t, id)
			return err
		}},
	} {
		for _, fault := range []struct {
			name     string
			response error
			allocErr error
			inactive bool
		}{
			{"reuse-allocation", store.ErrWriteConflict, raftengine.ErrLeadershipTransferInProgress, false},
			{"retryable-allocation", store.ErrWriteConflict, kv.ErrTxnLocked, false},
			{"lost-response", io.EOF, raftengine.ErrLeadershipTransferInProgress, false},
			{"legacy-conflict", store.ErrWriteConflict, raftengine.ErrLeadershipTransferInProgress, true},
		} {
			t.Run(op.name+"/"+fault.name, func(t *testing.T) {
				st := newRedisWireStore(t)
				coord := &fencedFloorReuseCoordinator{
					dedupTestCoordinator: newDedupTestCoordinator(st, 0, false),
					response:             fault.response,
					allocErr:             fault.allocErr,
				}
				opts := []RedisServerOption{WithOnePhaseTxnDedup(true)}
				if !fault.inactive {
					opts = append(opts, WithRedisTxnAttemptCapabilityGate(func(context.Context, []byte) error { return nil }))
				}
				s := NewRedisServer(nil, "", st, coord, nil, nil, opts...)
				t.Cleanup(s.Stop)
				err := op.run(t, s)
				require.Equal(t, 1, coord.dispatches)
				first := coord.first
				require.NotNil(t, first)
				require.Greater(t, first.CommitTS, first.StartTS)
				require.Zero(t, first.PrevCommitTS)
				require.NotEmpty(t, first.Elems)
				for _, elem := range first.Elems {
					landed, probeErr := st.CommittedVersionAt(t.Context(), elem.Key, first.CommitTS)
					require.NoError(t, probeErr)
					require.True(t, landed, "missing original write at its commit timestamp")
				}
				require.Equal(t, !fault.inactive, len(first.TxnAttemptID) != 0)
				if !fault.inactive && errors.Is(fault.response, store.ErrWriteConflict) {
					require.Equal(t, []uint64{first.StartTS}, coord.failedAfter)
				} else {
					require.Empty(t, coord.failedAfter)
				}
				require.ErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
				require.False(t, isRetryableRedisTxnErr(err))
				require.False(t, isTransientLeaderRedisError(err))
				require.False(t, kv.IsCertifiedCASMismatch(err))
				reply := &captureConn{}
				writeRedisError(reply, err)
				require.Equal(t, redisOutcomeUnknownReply, reply.lastErr)
			})
		}
	}
}

// The retry loops release their private pending record on terminal return.
// Check that allocation failure also leaves that record intact at the reuse
// boundary, including cached results that must never be returned as success.
func TestFencedFloorRedisReusePreservesAttempt(t *testing.T) {
	st := newRedisWireStore(t)
	coord := &fencedFloorReuseCoordinator{
		dedupTestCoordinator: newDedupTestCoordinator(st, 0, false),
		first:                &kv.OperationGroup[kv.OP]{StartTS: 3, CommitTS: 7},
		allocErr:             kv.ErrCeilingExpired,
	}
	server := NewRedisServer(nil, "", st, coord, nil, nil)
	t.Cleanup(server.Stop)
	// Fresh slices on each call detect in-place changes as well as replacement.
	elems := func() []*kv.Elem[kv.OP] {
		return []*kv.Elem[kv.OP]{{Op: kv.Put, Key: []byte("entry"), Value: []byte("value")}}
	}
	reads := func() [][]byte { return [][]byte{[]byte("boundary")} }
	t.Run("EXEC", func(t *testing.T) {
		attempt := func() *reusableExecTxn {
			return &reusableExecTxn{startTS: 3, commitTS: 7, elems: elems(), readKeys: reads(),
				results: []redisResult{{typ: resultBulk, bulk: []byte("value")}}}
		}
		pending := attempt()
		result, drop, err := server.dispatchExecReuse(t.Context(), pending)
		require.ErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
		require.False(t, drop)
		require.Nil(t, result)
		require.Equal(t, attempt(), pending)
	})
	t.Run("RPUSH", func(t *testing.T) {
		attempt := func() *reusableListPush {
			return &reusableListPush{startTS: 3, commitTS: 7, ops: elems(), readKeys: reads(), length: 4}
		}
		pending := attempt()
		length, drop, err := server.dispatchListPushReuse(t.Context(), pending)
		require.ErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
		require.False(t, drop)
		require.Zero(t, length)
		require.Equal(t, attempt(), pending)
	})
	t.Run("XADD", func(t *testing.T) {
		attempt := func() *reusableXAdd {
			return &reusableXAdd{startTS: 3, commitTS: 7, elems: elems(), readKeys: reads(),
				probeKey: []byte("entry"), id: "4-1"}
		}
		pending := attempt()
		id, drop, err := server.dispatchXAddReuse(t.Context(), []byte("stream"), pending)
		require.ErrorIs(t, err, kv.ErrTransactionOutcomeUnknown)
		require.False(t, drop)
		require.Empty(t, id)
		require.Equal(t, attempt(), pending)
	})
	require.Zero(t, coord.dispatches)
}
