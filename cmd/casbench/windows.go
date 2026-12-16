package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"time"

	"github.com/bootjp/elastickv/internal/casbenchmark"
	"github.com/bootjp/elastickv/internal/casbenchmark/meter"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const stableSamples = 2
const stableInterval = 100 * time.Millisecond

var errUndrained = errors.New("receiver work is not drained")

func (c *campaign) stable(ctx context.Context, initialize bool) error {
	ctx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	for sample := 0; sample < stableSamples; {
		identity, err := c.observe(ctx)
		if err != nil && !errors.Is(err, errUndrained) {
			return err
		}
		if errors.Is(err, errUndrained) {
			sample = 0
			if !waitUntil(ctx, time.Now().Add(stableInterval)) {
				return errors.WithStack(ctx.Err())
			}
			continue
		}
		if initialize && sample == 0 {
			c.identity = identity
		}
		if err := c.matchIdentity(identity); err != nil {
			return err
		}
		sample++
		if !waitUntil(ctx, time.Now().Add(stableInterval)) {
			return errors.WithStack(ctx.Err())
		}
	}
	return nil
}

func (c *campaign) matchIdentity(identity map[string]nodeIdentity) error {
	for address, node := range identity {
		if c.identity[address] != node {
			return fmt.Errorf("term/config/leader changed at %s", address)
		}
	}
	return nil
}

func (c *campaign) observe(ctx context.Context) (map[string]nodeIdentity, error) {
	identities := make(map[string]nodeIdentity)
	var committedPrefix uint64
	for address, conn := range c.connections {
		status, err := pb.NewRaftAdminClient(conn).Status(ctx, &pb.RaftAdminStatusRequest{})
		if err != nil {
			return nil, errors.WithStack(err)
		}
		if err := c.validateNode(status, address); err != nil {
			return nil, err
		}
		idle, err := c.windowRPC(ctx, address, "idle")
		if err != nil {
			return nil, err
		}
		if idle.InFlight != 0 {
			return nil, errUndrained
		}
		// A follower can be locally idle while missing the leader's suffix.
		// Do not carry that replication backlog into the next window.
		if len(identities) != 0 && status.CommitIndex != committedPrefix {
			return nil, errUndrained
		}
		committedPrefix = status.CommitIndex
		identities[address] = nodeIdentity{Term: status.Term, Config: status.ConfigurationIndex, Leader: status.LeaderAddress}
	}
	return identities, nil
}

func (c *campaign) validateNode(status *pb.RaftAdminStatusResponse, address string) error {
	if !status.SupportsReplicatedCatalogCas || !status.SupportsVersionAdoption || status.PendingConfChange {
		return fmt.Errorf("node %s is not capable/stable", address)
	}
	if status.LeaderAddress != c.config.Endpoint {
		return fmt.Errorf("leader mismatch at %s: %s", address, status.LeaderAddress)
	}
	if status.CommitIndex != status.AppliedIndex || status.LastLogIndex != status.CommitIndex || status.FsmPending != 0 {
		return errUndrained
	}
	return nil
}

func (c *campaign) windowRPC(ctx context.Context, address, action string) (meter.Result, error) {
	response := new(wrapperspb.BytesValue)
	ctx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	err := c.connections[address].Invoke(ctx, casbenchmark.Prefix+"Window", wrapperspb.String(action), response)
	var result meter.Result
	if err != nil {
		return result, errors.WithStack(err)
	}
	return result, errors.WithStack(json.Unmarshal(response.Value, &result))
}

func (c *campaign) window(ctx context.Context, spec trialSpec) (trialSummary, error) {
	if err := validateTrial(spec); err != nil {
		return trialSummary{}, err
	}
	if err := c.stable(ctx, false); err != nil {
		return trialSummary{}, err
	}
	before := make(map[int]knownHead, len(c.state.heads))
	for key, head := range c.state.heads {
		before[key] = head
	}
	if err := beginMeters(ctx, spec.Name, slices.Sorted(maps.Keys(c.connections)), c.windowRPC); err != nil {
		return trialSummary{}, err
	}
	fmt.Printf("%s rate=%d duration=%s\n", spec.Name, spec.Rate, spec.Duration)
	records, elapsed := executeTrial(ctx, spec, c.state.trialCaller(spec.Arm))
	summary := summarize(spec, records, elapsed)
	drainErr := c.stable(ctx, false)
	if err := c.finishWindow(ctx, spec, records, summary); err != nil {
		return summary, err
	}
	if summary.Unknown == 0 {
		if err := verifyChains(before, records); err != nil {
			return summary, err
		}
	}
	return summary, drainErr
}

func beginMeters(ctx context.Context, name string, addresses []string, rpc func(context.Context, string, string) (meter.Result, error)) error {
	for i, address := range addresses {
		if _, err := rpc(ctx, address, "begin:"+name); err != nil {
			// The failed call may have canceled the parent context. Roll back
			// acknowledged starts only, without touching pre-existing meters.
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), setupTimeout)
			defer cancel()
			result := errors.Wrapf(err, "begin meter at %s", address)
			for _, started := range addresses[:i] {
				_, endErr := rpc(cleanup, started, "end:"+name)
				result = errors.Join(result, errors.Wrapf(endErr, "end meter at %s", started))
			}
			return result
		}
	}
	return nil
}

func (c *campaign) finishWindow(ctx context.Context, spec trialSpec, records []eventRecord, summary trialSummary) error {
	// Remote metering can fail after a submitted write; preserve its history
	// before waiting for any unavailable node, without treating missing meters as zero.
	localErr := errors.CombineErrors(c.writeRecords(spec.Name+".jsonl", records), c.writeJSON(spec.Name+".summary.json", summary))
	c.summaries = append(c.summaries, summary)
	fmt.Printf("%s success=%d unknown=%d misses=%d unsent=%d p99=%s\n", spec.Name, summary.Success, summary.Unknown, summary.Missed, summary.Unsent, time.Duration(summary.SuccessP99NS))
	meters, failures, remoteErr := c.endMeters(ctx, spec.Name)
	localErr = errors.CombineErrors(localErr, c.writeJSON(spec.Name+".meters.json", meters))
	if len(failures) != 0 {
		localErr = errors.CombineErrors(localErr, c.writeJSON(spec.Name+".meter-errors.json", failures))
	}
	return errors.WithStack(errors.CombineErrors(localErr, remoteErr))
}

func (c *campaign) endMeters(ctx context.Context, name string) (map[string]meter.Result, map[string]string, error) {
	meters := make(map[string]meter.Result)
	failures := make(map[string]string)
	var combined error
	for address := range c.connections {
		result, err := c.windowRPC(ctx, address, "end:"+name)
		if err != nil {
			failures[address] = err.Error()
			combined = errors.CombineErrors(combined, errors.Wrapf(err, "end meter at %s", address))
			continue
		}
		meters[address] = result
	}
	return meters, failures, errors.WithStack(combined)
}

func (c *campaign) writeRecords(name string, records []eventRecord) error {
	file, err := c.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, privateFileMode)
	if err != nil {
		return errors.WithStack(err)
	}
	buffer := bufio.NewWriter(file)
	encoder := json.NewEncoder(buffer)
	for _, record := range records {
		if err := encoder.Encode(record); err != nil {
			_ = file.Close()
			return errors.WithStack(err)
		}
	}
	flushErr := buffer.Flush()
	closeErr := file.Close()
	return errors.WithStack(errors.CombineErrors(flushErr, closeErr))
}

type acceptedUpdate struct {
	key            int
	expected, next uint64
}

func verifyChains(before map[int]knownHead, records []eventRecord) error {
	var updates []acceptedUpdate
	for _, record := range records {
		for _, step := range record.Attempts {
			if step.Result == outcomeSuccess {
				updates = append(updates, acceptedUpdate{key: record.Key, expected: step.Expected, next: step.New})
			}
		}
	}
	slices.SortFunc(updates, func(a, b acceptedUpdate) int {
		if a.next < b.next {
			return -1
		}
		if a.next > b.next {
			return 1
		}
		return 0
	})
	cursors := make(map[int]uint64)
	for _, update := range updates {
		previous, found := cursors[update.key]
		if !found {
			previous = before[update.key].TS
		}
		if previous != update.expected || update.next <= previous {
			return fmt.Errorf("broken acknowledgment chain at key %d: expected=%d previous=%d next=%d", update.key, update.expected, previous, update.next)
		}
		cursors[update.key] = update.next
	}
	return nil
}

func (c *campaign) verifyHeads(ctx context.Context) error {
	// Verification is outside measurement and deliberately does not mutate tokens.
	group, verification := errgroup.WithContext(ctx)
	group.SetLimit(trialWorkers)
	for key, head := range c.state.heads {
		if verification.Err() != nil {
			break
		}
		group.Go(func() error { return c.verifyHead(verification, key, head) })
	}
	if err := group.Wait(); err != nil {
		return errors.WithStack(err)
	}
	if err := c.stable(ctx, false); err != nil {
		return err
	}
	return c.writeJSON("verified-heads.json", c.state.heads)
}

func (c *campaign) verifyHead(ctx context.Context, key int, head knownHead) error {
	ctx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	response, err := c.state.client.Get(ctx, &pb.GetRequest{Key: c.state.key(key), NeedCommitTs: true})
	if err != nil {
		return errors.WithStack(err)
	}
	if response.GetCommitTs() != head.TS || !bytes.Equal(response.Value, head.Value) {
		return fmt.Errorf("final head mismatch at key %d", key)
	}
	return nil
}
