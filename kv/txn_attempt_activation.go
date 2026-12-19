package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"log/slog"
	"math"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const raftEncodeTxnAttemptActivation byte = 0x66

var attemptControlKey = []byte(store.ReplicatedControlPrefix + "txn-attempt-v4")
var ErrTxnAttemptInactive = errors.New("transaction attempt format inactive for this Raft configuration")

type attemptNativeReader interface {
	NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool)
	AttemptGroupID() uint64
}

type attemptProofKey struct{}

func attemptMarker(group uint64, n raftengine.NativeConfiguration) []byte {
	// The native index covers address updates. Local listen addresses can
	// differ from the replicated advertised endpoints on the next leader.
	n.Members = nil
	raw, err := json.Marshal(struct {
		Group         uint64
		Configuration raftengine.NativeConfiguration
	}{group, n})
	if err != nil {
		return nil
	}
	digest := sha256.Sum256(raw)
	return append([]byte{raftEncodeTxnAttemptActivation}, digest[:]...)
}

func attemptRecorded(ctx context.Context, st store.MVCCStore, group uint64, n raftengine.NativeConfiguration) (bool, error) {
	value, err := st.GetAt(store.WithInternalControlRead(ctx, attemptControlKey), attemptControlKey, math.MaxUint64)
	if errors.Is(err, store.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	return len(value) == 1+sha256.Size && bytes.Equal(value, attemptMarker(group, n)), nil
}

func (g *ShardGroup) attemptCut() (raftengine.NativeConfiguration, uint64, bool) {
	reader, ok := g.Engine.(attemptNativeReader)
	if !ok || g.Store == nil {
		return raftengine.NativeConfiguration{}, 0, false
	}
	n, term, ok := reader.NativeConfigurationSnapshot()
	return n, term, ok && n.Index != 0 && term != 0 && len(n.Voters) > 0 && len(n.VotersOutgoing) == 0 && len(n.LearnersNext) == 0 && !n.AutoLeave
}

func (g *ShardGroup) CheckTxnAttempt(ctx context.Context) error {
	n, _, ok := g.attemptCut()
	if !ok {
		return ErrTxnAttemptInactive
	}
	active, err := attemptRecorded(ctx, g.Store, g.attemptGroupID(), n)
	if err != nil {
		return err
	}
	if !active {
		return ErrTxnAttemptInactive
	}
	return nil
}

// RunTxnAttemptActivation never waits for a peer on the user proposal path.
// A new configuration invalidates the old proof, including after snapshot restore.
func (g *ShardGroup) RunTxnAttemptActivation(ctx context.Context, group uint64, hook OperationAdmission, probe func(context.Context, string) error) error {
	const retryInterval, probeTimeout = 3 * time.Second, 5 * time.Second
	ticker := time.NewTicker(retryInterval)
	defer ticker.Stop()
	for {
		if g.Engine.State() == raftengine.StateLeader {
			bounded, cancel := context.WithTimeout(ctx, probeTimeout)
			_, err := admittedOperation(bounded, hook, group, AdmissionMaintenance, func(owned context.Context) (struct{}, error) { return struct{}{}, g.activateAttempts(owned, probe) })
			if err != nil && ctx.Err() == nil {
				slog.Warn("transaction receipt activation deferred", "group_id", group, "error", err)
			}
			cancel()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (g *ShardGroup) activateAttempts(ctx context.Context, probe func(context.Context, string) error) error {
	n, term, ok := g.attemptCut()
	if !ok {
		return ErrTxnAttemptInactive
	}
	if active, err := attemptRecorded(ctx, g.Store, g.attemptGroupID(), n); err != nil || active {
		return err
	}
	addresses := map[uint64]string{}
	for _, m := range n.Members {
		addresses[m.ID] = m.Address
	}
	for _, ids := range [][]uint64{n.Voters, n.Learners} {
		for _, id := range ids {
			if addresses[id] == "" {
				return ErrTxnAttemptInactive
			}
			if err := probe(ctx, addresses[id]); err != nil {
				return errors.WithStack(err)
			}
		}
	}
	p, ok := g.Proposer().(raftengine.TermFencedProposer)
	if !ok {
		return ErrTxnAttemptInactive
	}
	marker := attemptMarker(g.attemptGroupID(), n)
	ctx = context.WithValue(raftengine.WithProposalConfigurationFence(ctx, n.Index), attemptProofKey{}, marker)
	_, err := p.ProposeIfTerm(ctx, term, marker)
	return errors.WithStack(err)
}

func (f *kvFSM) applyAttemptActivation(ctx context.Context, data []byte) any {
	writer, ok := f.store.(store.ReplicatedControlStore)
	if !ok || len(data) != 1+sha256.Size || f.pendingApplyIdx == 0 {
		return haltErr(ErrTxnAttemptInactive)
	}
	if _, err := writer.ApplyReplicatedControlState(ctx, attemptControlKey, data, f.pendingApplyIdx); err != nil {
		return haltErr(errors.WithStack(err))
	}
	return nil
}

// ValidateAttemptProposal runs on the destination Raft owner before append.
// It must also cover forwarded requests and bypasses of the Redis adapter.
func (f *kvFSM) ValidateAttemptProposal(ctx context.Context, group uint64, data []byte, native func() *raftengine.NativeConfiguration) error {
	if err := f.validateTxnAttemptProposal(ctx, group, data, native); err != nil {
		return err
	}
	if raftengine.IsGenerationOnePhaseFrame(data) {
		return f.validateGenerationOnePhaseProposal(ctx, group, data, native())
	}
	return nil
}

func (f *kvFSM) validateTxnAttemptProposal(ctx context.Context, group uint64, data []byte, native func() *raftengine.NativeConfiguration) error {
	if len(data) == 0 {
		return nil
	}
	if data[0] == raftEncodeTxnAttemptActivation {
		proof, _ := ctx.Value(attemptProofKey{}).([]byte)
		n := native()
		if n == nil || !bytes.Equal(proof, data) || !bytes.Equal(data, attemptMarker(group, *n)) {
			return ErrTxnAttemptInactive
		}
		return nil
	}
	if !attemptPayload(data) {
		return nil
	}
	n := native()
	if n == nil {
		return ErrTxnAttemptInactive
	}
	active, err := attemptRecorded(ctx, f.store, group, *n)
	if err != nil {
		return err
	}
	if !active {
		return ErrTxnAttemptInactive
	}
	return nil
}

func attemptPayload(data []byte) bool {
	// The FSM accepts both tagged commands and legacy untagged protobuf.
	// Inspect both with the same decoder, including forwarded batches.
	reqs, _ := decodeRaftRequests(data)
	for _, req := range reqs {
		if req.GetObservedRouteVersion() == ObservedRouteVersionZero {
			return true
		}
		if !req.GetIsTxn() || len(req.Mutations) == 0 {
			continue
		}
		m := req.Mutations[0]
		if m != nil && isTxnMetaKey(m.Key) && len(m.Value) > 0 && m.Value[0] == txnMetaVersionV4 {
			return true
		}
	}
	return false
}

func IsTxnAttemptActivation(data []byte) bool {
	return len(data) == 1+sha256.Size && data[0] == raftEncodeTxnAttemptActivation
}

func (g *ShardGroup) attemptGroupID() uint64 {
	reader, ok := g.Engine.(attemptNativeReader)
	if !ok {
		return 0
	}
	return reader.AttemptGroupID()
}
