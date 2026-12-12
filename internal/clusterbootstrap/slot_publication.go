package clusterbootstrap

import (
	"bytes"
	"context"
	"crypto"
	"crypto/sha256"
	"slices"
	"time"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const slotMethod = "/BootstrapActivation/CommittedVote"

type witnessedSlot struct {
	command raftbootstrap.ActivationCommand
	receipt raftbootstrap.ActivationReceipt
	vote    raftbootstrap.SlotVote
}

// Called only after both the recovered receipt and the retained committed entry
// have been verified. The RPC returns this immutable vote; callers cannot ask a
// member to sign their proposed slot.
func (spec *GroupBootstrapSpec) rememberSlot(metadata store.RaftControlMetadataReader, entry raftbootstrap.EntryIdentity, payload []byte, published bool) error {
	d := spec.Domain
	if d == nil {
		return nil
	}
	if published {
		d.mu.Lock()
		delete(d.slots, entry.Group)
		d.mu.Unlock()
		return nil
	}
	if existing := d.witnessedSlot(entry.Group); existing != nil {
		return existing.matches(entry)
	}
	cmd, matched, err := raftbootstrap.ParseActivationCommand(payload)
	if err != nil || !matched || cmd.Proof != nil {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	member := spec.Config.Local.Member
	if !slotVoter(cmd.Manifest.Configuration.State, member) {
		return nil
	}
	slot, err := spec.signWitnessedSlot(metadata, entry, cmd)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.slots == nil {
		d.slots = make(map[uint64]*witnessedSlot)
	}
	d.slots[entry.Group] = slot
	return nil
}

func (spec *GroupBootstrapSpec) signWitnessedSlot(metadata store.RaftControlMetadataReader, entry raftbootstrap.EntryIdentity, cmd raftbootstrap.ActivationCommand) (*witnessedSlot, error) {
	key, err := raftbootstrap.ReceiptKey(entry)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	raw, err := metadata.ReadRaftControlMetadata(context.Background(), key)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	receipt, err := raftbootstrap.ParseActivationReceipt(raw)
	if err != nil || receipt.Entry != entry {
		return nil, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	signer, ok := spec.Config.ClientTLS.Certificates[0].PrivateKey.(crypto.Signer)
	if !ok {
		return nil, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	vote, err := raftbootstrap.SignSlotVote(receipt, spec.Config.Local.Member, signer)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if err := raftbootstrap.VerifySlotVote(receipt, cmd.Manifest, vote); err != nil {
		return nil, errors.WithStack(err)
	}
	return &witnessedSlot{cmd, receipt, vote}, nil
}

func (d *BootstrapDomain) witnessedSlot(group uint64) *witnessedSlot {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.slots[group]
}

func slotPeerMethod(group uint64) peersession.Method {
	return peersession.Method{Name: slotMethod, BoundRequest: func(b peersession.RequestBinding, request any) (peersession.Message, error) {
		r, ok := request.(*wrapperspb.BytesValue)
		if !ok || !bootstrapExactProto(r) || b.Group != group {
			return peersession.Message{}, peersession.ErrFormat
		}
		receipt, err := raftbootstrap.ParseActivationReceipt(r.Value)
		if err != nil || receipt.Entry.Group != group || receipt.Entry.Cluster != b.From.Cluster || receipt.Verdict != raftbootstrap.ActivationReceiptApplied {
			return peersession.Message{}, peersession.ErrFormat
		}
		return peersession.Message{From: b.From.Member, To: b.To.Member, Group: group, Traffic: peersession.Probe, Declaration: sha256.Sum256(r.Value)}, nil
	}, Reply: slotPeerReply}
}
func slotPeerReply(m peersession.Message, reply any) (peersession.Message, error) {
	r, ok := reply.(*wrapperspb.BytesValue)
	if !ok || !bootstrapExactProto(r) || len(r.Value) == 0 || len(r.Value) > 16384 {
		return peersession.Message{}, peersession.ErrFormat
	}
	m.From, m.To = m.To, m.From
	return m, nil
}

func registerSlotService(reg grpc.ServiceRegistrar, domain *BootstrapDomain, group uint64) {
	serve := func(ctx context.Context, request any) (any, error) { return domain.serveSlot(ctx, group, request) }
	reg.RegisterService(&grpc.ServiceDesc{ServiceName: "BootstrapActivation", HandlerType: (*interface{})(nil), Methods: []grpc.MethodDesc{{MethodName: "CommittedVote", Handler: func(srv any, ctx context.Context, decode func(any) error, intercept grpc.UnaryServerInterceptor) (any, error) {
		input := new(wrapperspb.BytesValue)
		if err := decode(input); err != nil {
			return nil, err
		}
		if intercept == nil {
			return nil, peersession.ErrDenied
		}
		return intercept(ctx, input, &grpc.UnaryServerInfo{Server: srv, FullMethod: slotMethod}, serve)
	}}}}, domain)
}

func publishWitnessedSlot(ctx context.Context, runtime *GroupRuntime, groups map[uint64]*kv.ShardGroup) {
	slot := runtime.BootstrapDomain.witnessedSlot(runtime.Spec.ID)
	if slot == nil || !needsSlotPublication(ctx, runtime, slot) {
		return
	}
	cmd := slot.command
	proof := &raftbootstrap.SlotProof{Receipt: slot.receipt, Votes: []raftbootstrap.SlotVote{slot.vote}}
	raw, err := raftbootstrap.EncodeActivationReceipt(slot.receipt)
	if err != nil {
		return
	}
	for _, member := range cmd.Manifest.Configuration.Members {
		if proof.Verify(cmd) == nil {
			break
		}
		if member.ID == slot.vote.Member {
			continue
		}
		vote, err := fetchSlotVote(ctx, runtime, member, raw)
		if err == nil && raftbootstrap.VerifySlotVote(slot.receipt, cmd.Manifest, vote) == nil {
			proof.Votes = append(proof.Votes, vote)
		}
	}
	cmd.Proof = proof
	payload, err := raftbootstrap.EncodeActivationCommand(cmd)
	if err == nil {
		attemptBootstrapActivation(ctx, runtime, groups, payload)
	}
}

func fetchSlotVote(ctx context.Context, runtime *GroupRuntime, member raftbootstrap.Member, raw []byte) (raftbootstrap.SlotVote, error) {
	if runtime.BootstrapNetwork == nil {
		return raftbootstrap.SlotVote{}, peersession.ErrDenied
	}
	c := runtime.BootstrapNetwork.Control
	call, stop, err := c.begin(ctx)
	if err != nil {
		return raftbootstrap.SlotVote{}, err
	}
	defer stop()
	call, cancel := context.WithTimeout(call, time.Second)
	defer cancel()
	group := runtime.Spec.ID
	local, peer, err := c.target(group, member.Address)
	if err != nil {
		return raftbootstrap.SlotVote{}, err
	}
	reply := new(wrapperspb.BytesValue)
	err = c.invokePeerSession(call, group, member.Address, slotMethod, wrapperspb.Bytes(raw), reply, local, peer, false)
	return raftbootstrap.SlotVote{Member: member.ID, Signature: reply.Value}, err
}
func (domain *BootstrapDomain) serveSlot(ctx context.Context, group uint64, request any) (any, error) {
	receipt := peersession.CapturedReceipt(ctx)
	r, ok := request.(*wrapperspb.BytesValue)
	if !ok || receipt == nil {
		return nil, peersession.ErrDenied
	}
	slot := domain.witnessedSlot(group)
	if slot == nil {
		return nil, peersession.ErrDenied
	}
	raw, err := raftbootstrap.EncodeActivationReceipt(slot.receipt)
	msg := receipt.Message()
	if err != nil || !matchesSlotVoteRequest(msg, group, slot.vote.Member, raw, r.Value) || receipt.Check(ctx) != nil {
		return nil, peersession.ErrDenied
	}
	return wrapperspb.Bytes(bytes.Clone(slot.vote.Signature)), nil
}

func slotVoter(state raftbootstrap.ConfState, member uint64) bool {
	return slices.Contains(state.Voters, member) || slices.Contains(state.VotersOutgoing, member)
}

func matchesSlotVoteRequest(msg peersession.Message, group, member uint64, raw, request []byte) bool {
	return msg.Group == group && msg.Traffic == peersession.Probe && msg.To == member && msg.Declaration == sha256.Sum256(raw) && bytes.Equal(raw, request)
}

func (s *witnessedSlot) matches(entry raftbootstrap.EntryIdentity) error {
	if s.receipt.Entry != entry {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return nil
}

func needsSlotPublication(ctx context.Context, r *GroupRuntime, slot *witnessedSlot) bool {
	e := r.snapshotEngine()
	if e == nil || e.State() != raftengine.StateLeader {
		return false
	}
	metadata, ok := r.Store.(kv.BootstrapMetadataReader)
	if !ok {
		return false
	}
	cmd, err := kv.ReadSlotPublication(ctx, metadata, slot.command.Manifest.Identity)
	if errors.Is(err, store.ErrKeyNotFound) {
		return true
	}
	if err == nil && cmd.Proof.Receipt == slot.receipt {
		d := r.BootstrapDomain
		d.mu.Lock()
		if d.slots[r.Spec.ID] == slot {
			delete(d.slots, r.Spec.ID)
		}
		d.mu.Unlock()
	}
	return false
}
