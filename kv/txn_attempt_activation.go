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
	pb "github.com/bootjp/elastickv/proto"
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
	return n, term, ok && term != 0 && stableAttemptConfiguration(n)
}

func stableAttemptConfiguration(n raftengine.NativeConfiguration) bool {
	return n.Index != 0 && len(n.Voters) > 0 && len(n.VotersOutgoing) == 0 && len(n.LearnersNext) == 0 && !n.AutoLeave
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
	return g.RunAttemptActivations(ctx, group, hook, probe, nil)
}

// RunAttemptActivations certifies V4 before each optional group format.
func (g *ShardGroup) RunAttemptActivations(ctx context.Context, group uint64, hook OperationAdmission, probe func(context.Context, string) error, formatProbe GroupFormatProbe) error {
	const retryInterval, probeTimeout = 3 * time.Second, 5 * time.Second
	ticker := time.NewTicker(retryInterval)
	defer ticker.Stop()
	for {
		if g.Engine.State() == raftengine.StateLeader {
			bounded, cancel := context.WithTimeout(ctx, probeTimeout)
			_, err := admittedOperation(bounded, hook, group, AdmissionMaintenance, func(owned context.Context) (struct{}, error) {
				if err := g.activateAttempts(owned, probe); err != nil {
					return struct{}{}, err
				}
				if formatProbe != nil {
					return struct{}{}, g.activateGroupFormats(owned, formatProbe)
				}
				return struct{}{}, nil
			})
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
	if err := probeAttemptMembers(ctx, n, func(c context.Context, address string, _ uint64) error { return probe(c, address) }); err != nil {
		return err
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

func probeAttemptMembers(ctx context.Context, n raftengine.NativeConfiguration, probe func(context.Context, string, uint64) error) error {
	addresses := map[uint64]string{}
	for _, m := range n.Members {
		if _, ok := addresses[m.ID]; ok {
			return ErrTxnAttemptInactive
		}
		addresses[m.ID] = m.Address
	}
	for _, ids := range [][]uint64{n.Voters, n.Learners} {
		for _, id := range ids {
			if id == 0 || addresses[id] == "" {
				return ErrTxnAttemptInactive
			}
			if err := probe(ctx, addresses[id], id); err != nil {
				return errors.WithStack(err)
			}
		}
	}
	return nil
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
func (f *kvFSM) ValidateAttemptProposal(ctx context.Context, group uint64, data []byte, features raftengine.RequiredFeatures, native func() *raftengine.NativeConfiguration) error {
	if raftengine.IsTxnOwnerProtocol(data) {
		if !features.TxnOwners {
			return ErrTxnOwnerInactive
		}
		return f.validateOwnerProposal(ctx, group, data, native())
	}
	if raftengine.IsDynamoReceiptFrame(data) {
		return f.validateDynamoReceiptProposal(ctx, group, data, native())
	}
	if err := f.validateTxnAttemptProposal(ctx, group, data, features.TxnOwners, native); err != nil {
		return err
	}
	if raftengine.IsGenerationOnePhaseFrame(data) {
		return f.validateGenerationOnePhaseProposal(ctx, group, data, native())
	}
	return nil
}

func (f *kvFSM) validateTxnAttemptProposal(ctx context.Context, group uint64, data []byte, owners bool, native func() *raftengine.NativeConfiguration) error {
	if len(data) == 0 {
		return nil
	}
	if data[0] == raftEncodeTxnAttemptActivation {
		return validateAttemptMarker(ctx, group, data, native())
	}
	reqs, _ := decodeRaftRequests(data)
	if err := validateUnframedTxn(reqs, owners); err != nil {
		return err
	}
	if !attemptPayload(reqs) {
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

func validateAttemptMarker(ctx context.Context, group uint64, data []byte, n *raftengine.NativeConfiguration) error {
	proof, _ := ctx.Value(attemptProofKey{}).([]byte)
	if n == nil || !bytes.Equal(proof, data) || !bytes.Equal(data, attemptMarker(group, *n)) {
		return ErrTxnAttemptInactive
	}
	return nil
}

func attemptPayload(reqs []*pb.Request) bool {
	// The FSM accepts both tagged commands and legacy untagged protobuf.
	// Inspect both with the same decoder, including forwarded batches.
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
