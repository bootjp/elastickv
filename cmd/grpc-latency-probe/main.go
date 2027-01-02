// grpc-latency-probe exercises the public data services on an isolated cluster.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	timeout      = 5 * time.Second
	pageSize     = 64
	scanKeys     = 256
	historyKeys  = 1152
	historyBytes = 64 * 1024
	valueBytes   = 256
	readKey      = "perf-grpc/point"
	scanPrefix   = "perf-grpc/scan/"
	rawGetOp     = "RawGet"
	rawPutOp     = "RawPut"
	putOp        = "Put"
	leaderRole   = "leader"
	followerRole = "follower"
	startMargin  = 200 * time.Millisecond
	defaultCount = 300
	defaultRate  = 80 * time.Millisecond
	noncommit    = "proven_noncommit"
)

var mixedOperations = []string{rawPutOp, rawGetOp, "RawScanAt", "Get", "Scan"}
var roles = []string{leaderRole, followerRole}

type probe struct {
	raw pb.RawKVClient
	txn pb.TransactionalKVClient
}

type reply struct {
	message  proto.Message
	received time.Time
}

func received(msg proto.Message) reply {
	return reply{message: msg, received: time.Now()}
}

type sample struct {
	Sequence    int     `json:"sequence"`
	WireNS      int64   `json:"wire_ns"`
	ScheduledNS int64   `json:"scheduled_ns"`
	Bytes       int     `json:"response_bytes"`
	Outcome     string  `json:"outcome"`
	Error       *string `json:"error"`
}

func newProbe(address string) (probe, *grpc.ClientConn, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return probe{}, nil, fmt.Errorf("connect to %s: %w", address, err)
	}
	return probe{raw: pb.NewRawKVClient(conn), txn: pb.NewTransactionalKVClient(conn)}, conn, nil
}

func keyAt(prefix string, i int) []byte {
	return fmt.Appendf(nil, "%s%06d", prefix, i)
}

func endOf(prefix string) []byte {
	// All fixture prefixes end in '/' and the following byte is an ASCII digit.
	return append([]byte(prefix[:len(prefix)-1]), '0')
}

func valueAt(i int) []byte {
	value := bytes.Repeat([]byte{'x'}, valueBytes)
	copy(value, fmt.Appendf(nil, "%06d", i))
	return value
}

func writePrefix(phase, role, op string) string {
	return "perf-grpc/writes/" + phase + "/" + role + "/" + op + "/"
}

func (p probe) seed() error {
	if _, err := p.rawPut([]byte(readKey), valueAt(0)); err != nil {
		return err
	}
	for i := range scanKeys {
		if _, err := p.rawPut(keyAt(scanPrefix, i), valueAt(i)); err != nil {
			return err
		}
	}
	value := bytes.Repeat([]byte{'h'}, historyBytes)
	for i := range historyKeys {
		if _, err := p.rawPut(keyAt("perf-grpc/history/", i), value); err != nil {
			return err
		}
	}
	return nil
}

func (p probe) rawPut(key, value []byte) (reply, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	msg, err := p.raw.RawPut(ctx, &pb.RawPutRequest{Key: key, Value: value})
	result := received(msg)
	if err == nil && (!msg.GetSuccess() || msg.GetCommitIndex() == 0) {
		err = errors.New("missing RawPut acknowledgment")
	}
	return result, err
}

func (p probe) put(key, value []byte) (reply, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	msg, err := p.txn.Put(ctx, &pb.PutRequest{Key: key, Value: value})
	result := received(msg)
	if err == nil && (!msg.GetSuccess() || msg.GetCommitIndex() == 0) {
		err = errors.New("missing Put acknowledgment")
	}
	return result, err
}

func (p probe) get(raw bool) (reply, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if raw {
		msg, err := p.raw.RawGet(ctx, &pb.RawGetRequest{Key: []byte(readKey)})
		result := received(msg)
		if err == nil && (!msg.GetExists() || !bytes.Equal(msg.GetValue(), valueAt(0))) {
			err = errors.New("incorrect RawGet value")
		}
		return result, err
	}
	msg, err := p.txn.Get(ctx, &pb.GetRequest{Key: []byte(readKey)})
	result := received(msg)
	if err == nil && (msg.GetMissing() || !bytes.Equal(msg.GetValue(), valueAt(0))) {
		err = errors.New("incorrect Get value")
	}
	return result, err
}

func checkRow(key, value []byte, prefix string, i int) error {
	if !bytes.Equal(key, keyAt(prefix, i)) || !bytes.Equal(value, valueAt(i)) {
		return fmt.Errorf("incorrect scan row %d for %s", i, prefix)
	}
	return nil
}

func (p probe) rawPage(prefix string, offset, total int, accepted []int) (reply, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	msg, err := p.raw.RawScanAt(ctx, &pb.RawScanAtRequest{
		StartKey: pageStart(prefix, offset, accepted), EndKey: endOf(prefix), Limit: pageSize,
	})
	result := received(msg)
	if err != nil {
		return result, fmt.Errorf("RawScanAt: %w", err)
	}
	rows := msg.GetKv()
	want := min(pageSize, total-offset)
	if len(rows) != want || msg.HasNext == nil || msg.GetHasNext() != (offset+want < total) {
		return result, fmt.Errorf("RawScanAt offset %d: got %d rows, want %d; has_next=%v", offset, len(rows), want, msg.GetHasNext())
	}
	for i, row := range rows {
		if err := checkRow(row.GetKey(), row.GetValue(), prefix, fixtureIndex(offset+i, accepted)); err != nil {
			return result, err
		}
	}
	return result, nil
}

func (p probe) txnPage(offset int) (reply, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	msg, err := p.txn.Scan(ctx, &pb.ScanRequest{
		StartKey: pageStart(scanPrefix, offset, nil), EndKey: endOf(scanPrefix), Limit: pageSize,
	})
	result := received(msg)
	if err != nil {
		return result, fmt.Errorf("transactional scan: %w", err)
	}
	rows := msg.GetKv()
	if want := min(pageSize, scanKeys-offset); len(rows) != want {
		return result, fmt.Errorf("transactional scan offset %d: got %d rows, want %d", offset, len(rows), want)
	}
	for i, row := range rows {
		if row.GetError() != nil {
			return result, fmt.Errorf("transactional scan row %d returned a key error", offset+i)
		}
		if err := checkRow(row.GetKey(), row.GetValue(), scanPrefix, offset+i); err != nil {
			return result, err
		}
	}
	return result, nil
}

func fixtureIndex(i int, accepted []int) int {
	if accepted == nil {
		return i
	}
	return accepted[i]
}

func pageStart(prefix string, offset int, accepted []int) []byte {
	if offset == 0 {
		return []byte(prefix)
	}
	return append(keyAt(prefix, fixtureIndex(offset-1, accepted)), 0)
}

func (p probe) invoke(op, prefix string, i int) (reply, error) {
	switch op {
	case rawGetOp, "Get":
		return p.get(op == rawGetOp)
	case rawPutOp:
		return p.rawPut(keyAt(prefix, i), valueAt(i))
	case putOp:
		return p.put(keyAt(prefix, i), valueAt(i))
	case "RawScanAt":
		return p.rawPage(scanPrefix, 0, scanKeys, nil)
	case "Scan":
		return p.txnPage(0)
	default:
		return reply{}, fmt.Errorf("invalid operation %q", op)
	}
}

func (p probe) warm() error {
	for _, raw := range []bool{true, false} {
		if _, err := p.get(raw); err != nil {
			return err
		}
	}
	for offset := 0; offset < scanKeys; offset += pageSize {
		if _, err := p.rawPage(scanPrefix, offset, scanKeys, nil); err != nil {
			return err
		}
		if _, err := p.txnPage(offset); err != nil {
			return err
		}
	}
	if _, err := p.txnPage(scanKeys); err != nil {
		return err
	}
	if _, err := p.rawPut([]byte("perf-grpc/warm/raw"), valueAt(0)); err != nil {
		return err
	}
	_, err := p.put([]byte("perf-grpc/warm/txn"), valueAt(0))
	return err
}

func (p probe) verify(phase string, count int, input map[string]map[string][]sample) error {
	for _, role := range roles {
		for _, op := range []string{rawPutOp, putOp} {
			prefix := writePrefix(phase, role, op)
			attempts := input[role][op]
			if len(attempts) != count {
				return fmt.Errorf("verify %s: got %d attempts, want %d", prefix, len(attempts), count)
			}
			accepted := make([]int, 0, count)
			for _, attempt := range attempts {
				if attempt.Outcome == "ok" {
					accepted = append(accepted, attempt.Sequence)
				}
			}
			for offset := 0; offset < max(1, len(accepted)); offset += pageSize {
				if _, err := p.rawPage(prefix, offset, len(accepted), accepted); err != nil {
					return fmt.Errorf("verify %s: %w", prefix, err)
				}
			}
		}
	}
	return nil
}

func sampleOutcome(op string, err error) (string, *string) {
	if err == nil {
		return "ok", nil
	}
	rpcStatus := status.Convert(err)
	detail := rpcStatus.Err().Error()
	for _, item := range rpcStatus.Details() {
		if info, ok := item.(*errdetails.ErrorInfo); ok {
			if op == putOp && rpcStatus.Code() == codes.Aborted &&
				info.GetDomain() == "elastickv.public.grpc" && info.GetReason() == "PROVEN_NONCOMMIT" {
				return noncommit, nil
			}
			detail += " (" + info.GetReason() + ")"
		}
	}
	return "error", &detail
}

func (p probe) measure(op, prefix string, start time.Time, interval time.Duration, count int, writes *sync.Mutex) []sample {
	samples := make([]sample, 0, count)
	last := start.Add(time.Duration(count)*interval + timeout)
	for i := range count {
		due := start.Add(time.Duration(i) * interval)
		time.Sleep(time.Until(due))
		if writes != nil {
			writes.Lock()
		}
		sent := time.Now()
		if sent.After(last) {
			if writes != nil {
				writes.Unlock()
			}
			break
		}
		response, err := p.invoke(op, prefix, i)
		if writes != nil {
			writes.Unlock()
		}
		end := response.received
		outcome, failure := sampleOutcome(op, err)
		result := sample{Sequence: i, WireNS: end.Sub(sent).Nanoseconds(), ScheduledNS: end.Sub(due).Nanoseconds(),
			Outcome: outcome, Error: failure}
		if err == nil {
			result.Bytes = proto.Size(response.message)
		}
		samples = append(samples, result)
		if failure != nil {
			break
		}
	}
	return samples
}

func measure(leader, follower probe, phase string, interval time.Duration, count int) error {
	endpoints := []probe{leader, follower}
	for _, p := range endpoints {
		if err := p.warm(); err != nil {
			return fmt.Errorf("warm probe: %w", err)
		}
	}
	results := map[string]map[string][]sample{
		leaderRole:   make(map[string][]sample),
		followerRole: make(map[string][]sample),
	}
	measureWave(endpoints, mixedOperations, phase, interval, count, results)
	// Mixed-load controls returned proven noncommits for follower Put on
	// identical builds. Measure transactional Put in a separate wave.
	measureWave(endpoints, []string{putOp}, phase, interval, count, results)
	if err := json.NewEncoder(os.Stdout).Encode(results); err != nil {
		return fmt.Errorf("write samples: %w", err)
	}
	return nil
}

func measureWave(endpoints []probe, operations []string, phase string, interval time.Duration,
	count int, results map[string]map[string][]sample,
) {
	var wg sync.WaitGroup
	var lock, writes sync.Mutex
	start := time.Now().Add(startMargin)
	slots := len(operations) * len(roles)
	for roleIndex, role := range roles {
		p := endpoints[roleIndex]
		for opIndex, op := range operations {
			slot := opIndex*len(roles) + roleIndex
			due := start.Add(interval * time.Duration(slot) / time.Duration(slots))
			wg.Go(func() {
				// Independent client writes can reach the leader in a different
				// order from timestamp allocation. Keep one write in flight
				// and count time waiting for it in scheduled latency.
				var writeSlot *sync.Mutex
				if op == rawPutOp || op == putOp {
					writeSlot = &writes
				}
				samples := p.measure(op, writePrefix(phase, role, op), due, interval, count, writeSlot)
				lock.Lock()
				results[role][op] = samples
				lock.Unlock()
			})
		}
	}
	wg.Wait()
}

func measurePair(leader probe, followerAddr, phase string, interval time.Duration, count int) error {
	follower, conn, err := newProbe(followerAddr)
	if err != nil {
		return err
	}
	defer conn.Close()
	return measure(leader, follower, phase, interval, count)
}

func verifyInput(voter probe, phase string, count int) error {
	var samples map[string]map[string][]sample
	if err := json.NewDecoder(os.Stdin).Decode(&samples); err != nil {
		return fmt.Errorf("read write evidence: %w", err)
	}
	return voter.verify(phase, count, samples)
}

func run() error {
	mode := flag.String("mode", "measure", "seed, measure, or verify")
	leaderAddr := flag.String("leader", "", "loopback Raft endpoint")
	followerAddr := flag.String("follower", "", "loopback follower endpoint for measurement")
	phase := flag.String("phase", "", "healthy or one_follower_down")
	count := flag.Int("count", defaultCount, "samples per operation and endpoint")
	interval := flag.Duration("interval", defaultRate, "time between scheduled operations per stream")
	flag.Parse()
	if *count <= 0 || *interval <= 0 {
		return errors.New("count and interval must be positive")
	}
	leader, conn, err := newProbe(*leaderAddr)
	if err != nil {
		return err
	}
	defer conn.Close()
	if *mode == "seed" {
		return leader.seed()
	}
	if *phase != "healthy" && *phase != "one_follower_down" {
		return fmt.Errorf("invalid phase %q", *phase)
	}
	switch *mode {
	case "verify":
		return verifyInput(leader, *phase, *count)
	case "measure":
		return measurePair(leader, *followerAddr, *phase, *interval, *count)
	default:
		return fmt.Errorf("invalid mode %q", *mode)
	}
}

func main() {
	if err := run(); err != nil {
		slog.Error("gRPC latency probe failed", "error", err)
		os.Exit(1)
	}
}
