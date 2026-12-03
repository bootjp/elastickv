package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/bootjp/elastickv/internal/casbenchmark"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type knownHead struct {
	TS    uint64 `json:"ts,string"`
	Value []byte `json:"value"`
}

type loadState struct {
	connection *grpc.ClientConn
	client     pb.TransactionalKVClient
	prefix     string
	cell       string
	tokens     [][]uint64
	mu         sync.Mutex
	heads      map[int]knownHead
	initial    map[int]knownHead
}

func seedState(ctx context.Context, conn *grpc.ClientConn, prefix, cell string) (*loadState, error) {
	count := uint32(primaryKeys)
	if cell == cellHot {
		count = 1
	}
	state := &loadState{connection: conn, client: pb.NewTransactionalKVClient(conn), prefix: prefix, cell: cell,
		tokens: make([][]uint64, trialWorkers), heads: make(map[int]knownHead), initial: make(map[int]knownHead)}
	value := make([]byte, trialValueBytes)
	for first := uint32(0); first < count; first += casbenchmark.MaxSeedKeys {
		last := min(first+casbenchmark.MaxSeedKeys, count)
		stamp, err := seedBatch(ctx, conn, casbenchmark.SeedRequest{Prefix: prefix, First: first, Count: last - first, Value: value})
		if err != nil {
			return nil, err
		}
		for key := first; key < last; key++ {
			state.heads[int(key)] = knownHead{TS: stamp, Value: value}
			state.initial[int(key)] = knownHead{TS: stamp, Value: value}
		}
	}
	for worker := range state.tokens {
		state.tokens[worker] = make([]uint64, count)
		for key, head := range state.heads {
			state.tokens[worker][key] = head.TS
		}
	}
	return state, nil
}

func seedBatch(ctx context.Context, conn *grpc.ClientConn, input casbenchmark.SeedRequest) (uint64, error) {
	body, err := json.Marshal(input)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	ctx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	response := new(wrapperspb.BytesValue)
	if err := conn.Invoke(ctx, casbenchmark.Prefix+"Seed", wrapperspb.Bytes(body), response); err != nil {
		return 0, errors.WithStack(err)
	}
	var result casbenchmark.SeedResponse
	if err := json.Unmarshal(response.Value, &result); err != nil {
		return 0, errors.WithStack(err)
	}
	if result.CommitTS == 0 {
		return 0, fmt.Errorf("seed lacks timestamp proof")
	}
	return result.CommitTS, nil
}

func (s *loadState) key(index int) []byte { return []byte(fmt.Sprintf("%s%06d", s.prefix, index)) }

func updateValue(item arrival) []byte {
	value := make([]byte, trialValueBytes)
	copy(value, item.Run+":"+strconv.Itoa(item.ID)+":"+strconv.Itoa(item.Key))
	return value
}

func (s *loadState) trialCaller(arm string) trialCall {
	return func(ctx context.Context, item arrival, worker int, start time.Time) eventRecord {
		record := eventRecord{arrival: item, Worker: worker}
		deadline := start.Add(time.Duration(item.ScheduledNS) + operationDeadline)
		if !time.Now().Before(deadline) {
			record.Outcome, record.EndNS = outcomeExpired, time.Since(start).Nanoseconds()
			return record
		}
		ctx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		s.runOperation(ctx, arm, item, worker, start, &record)
		record.EndNS = time.Since(start).Nanoseconds()
		return record
	}
}

func (s *loadState) runOperation(ctx context.Context, arm string, item arrival, worker int, start time.Time, record *eventRecord) {
	value := updateValue(item)
	for attempt := 0; attempt < maxAttempts; attempt++ {
		expected := s.tokens[worker][item.Key]
		response, step := s.update(ctx, arm, &pb.CompareAndSwapRequest{Key: s.key(item.Key), Value: value, ExpectedCommitTs: expected}, start)
		record.Attempts = append(record.Attempts, step)
		if step.Result == outcomeSuccess {
			s.confirm(worker, item.Key, response.GetNewCommitTs(), value)
			record.Outcome = outcomeSuccess
			return
		}
		if step.Result != outcomeMismatch && step.Result != outcomeRejected {
			record.Outcome = outcomeUnknown
			return
		}
		if attempt == maxAttempts-1 {
			record.Outcome = outcomeExhausted
			return
		}
		if step.Result == outcomeMismatch && !s.refresh(ctx, worker, item.Key, record) {
			record.Outcome = outcomeRefreshError
			return
		}
		if !waitUntil(ctx, time.Now().Add(retryDelay(item.Seed, item.ID, attempt))) {
			record.Outcome = outcomeExpired
			return
		}
	}
}

func retryDelay(seed uint64, id, attempt int) time.Duration {
	if id < 0 || attempt < 0 || attempt >= maxAttempts-1 {
		return 0
	}
	rng := deterministicStream{seed: seed + uint64(id), counter: uint64(attempt)}
	bound := uint32(time.Millisecond) << attempt
	return time.Duration(rng.bounded(bound + 1))
}

func (s *loadState) update(ctx context.Context, arm string, req *pb.CompareAndSwapRequest, start time.Time) (*pb.CompareAndSwapResponse, attemptRecord) {
	step := attemptRecord{Expected: req.ExpectedCommitTs, SentNS: time.Since(start).Nanoseconds()}
	response := new(pb.CompareAndSwapResponse)
	var err error
	if arm == armCAS {
		response, err = s.client.CompareAndSwap(ctx, req)
	} else {
		err = s.connection.Invoke(ctx, casbenchmark.Prefix+"Fresh", req, response)
	}
	step.EndNS, step.Result = time.Since(start).Nanoseconds(), classifyUpdate(arm, req.ExpectedCommitTs, response, err)
	if err != nil {
		step.Code = status.Code(err).String()
	}
	if step.Result == outcomeSuccess {
		step.New = response.GetNewCommitTs()
	}
	return response, step
}

func classifyUpdate(arm string, expected uint64, response *pb.CompareAndSwapResponse, err error) string {
	if err == nil {
		if response.GetMismatch() {
			return outcomeMismatch
		}
		if response.GetNewCommitTs() > expected {
			return outcomeSuccess
		}
		return outcomeUnknown
	}
	if status.Code(err) != codes.Aborted {
		return outcomeUnknown
	}
	if arm == armFresh {
		return outcomeRejected
	}
	for _, detail := range status.Convert(err).Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if ok && info.Domain == "elastickv.public.grpc" && info.Reason == "PROVEN_NONCOMMIT" {
			return outcomeRejected
		}
	}
	return outcomeUnknown
}

func (s *loadState) confirm(worker, key int, ts uint64, value []byte) {
	s.tokens[worker][key] = ts
	s.mu.Lock()
	defer s.mu.Unlock()
	if ts > s.heads[key].TS {
		s.heads[key] = knownHead{TS: ts, Value: value}
	}
}

func (s *loadState) refresh(ctx context.Context, worker, key int, record *eventRecord) bool {
	record.Reads++
	response, err := s.client.Get(ctx, &pb.GetRequest{Key: s.key(key), NeedCommitTs: true})
	if err != nil || response.GetCommitTs() == 0 {
		return false
	}
	s.tokens[worker][key] = response.GetCommitTs()
	return true
}
