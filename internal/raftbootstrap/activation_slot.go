package raftbootstrap

import (
	"bytes"
	"crypto"
	"crypto/x509"
	"encoding/binary"
	"slices"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

// SlotProof is published by a subsequent Raft entry. Each voter signs the
// immutable Applied receipt only after witnessing the committed plaintext entry.
type SlotProof struct {
	Receipt ActivationReceipt
	Votes   []SlotVote
}

type SlotVote struct {
	Member    uint64
	Signature []byte
}

func slotStatement(receipt ActivationReceipt, member uint64) ([]byte, error) {
	if receipt.Verdict != ActivationReceiptApplied || member == 0 {
		return nil, ErrInvalid
	}
	raw, err := EncodeActivationReceipt(receipt)
	if err != nil {
		return nil, err
	}
	return append(binary.BigEndian.AppendUint64([]byte("elastickv/bootstrap/activation-slot/v2\x00"), member), raw...), nil
}

func SignSlotVote(receipt ActivationReceipt, member uint64, signer crypto.Signer) (SlotVote, error) {
	message, err := slotStatement(receipt, member)
	if err != nil || signer == nil {
		return SlotVote{}, ErrInvalid
	}
	sig, err := signBaselineMessage(signer, message)
	return SlotVote{Member: member, Signature: sig}, err
}

func (p *SlotProof) Verify(command ActivationCommand) error {
	manifest := command.Manifest
	digest, err := BaselineManifestDigest(manifest)
	if err != nil || p == nil {
		return ErrInvalid
	}
	r := p.Receipt
	if r.Witness != command.Witness || r.ManifestDigest != digest || r.OperationID != manifest.OperationID ||
		r.Entry.Index <= manifest.CommitIndex || r.Entry.Term < manifest.CommitTerm || r.Verdict != ActivationReceiptApplied {
		return ErrInconsistent
	}
	if err := r.verifyOriginal(command); err != nil {
		return err
	}
	return p.verifyQuorum(manifest)
}

func InitialActivationPolicy(baseline BaselineContext, index uint64) (PolicyRecord, error) {
	digest, err := ConfigurationDigest(baseline.Configuration)
	if err != nil {
		return PolicyRecord{}, errors.WithStack(err)
	}
	policy := PolicyRecord{Version: PolicyVersion, Identity: baseline.Identity,
		BaselineDigest: digest, Minimum: baseline.Minimum, ActivationIndex: index, Generation: 1,
		LastConfigurationIndex: baseline.Configuration.Index, Configuration: baseline.Configuration}
	if _, err := MarshalPolicyRecord(policy); err != nil {
		return PolicyRecord{}, errors.WithStack(err)
	}
	return policy, nil
}

func (r ActivationReceipt) verifyOriginal(cmd ActivationCommand) error {
	cmd.Proof = nil
	raw, err := EncodeActivationCommand(cmd)
	if err != nil {
		return err
	}
	if raftengine.NewAppliedEntryIdentity(r.Entry.Index, r.Entry.Term, 0, raw).Digest != r.Entry.Digest {
		return ErrInconsistent
	}
	policy, err := InitialActivationPolicy(cmd.Manifest.BaselineContext, r.Entry.Index)
	if err != nil {
		return err
	}
	digest, err := PolicyDigest(policy)
	if err != nil || digest != r.PolicyDigest {
		return ErrInconsistent
	}
	return nil
}
func (p *SlotProof) verifyQuorum(manifest BaselineManifest) error {
	state := manifest.Configuration.State
	seen := make(map[uint64]bool)
	for _, vote := range p.Votes {
		if seen[vote.Member] || !isSlotVoter(state, vote.Member) {
			return ErrInvalid
		}
		if err := VerifySlotVote(p.Receipt, manifest, vote); err != nil {
			return err
		}
		seen[vote.Member] = true
	}
	if !hasSlotMajority(state.Voters, seen) || !hasSlotMajority(state.VotersOutgoing, seen) {
		return ErrInconsistent
	}
	return nil
}
func isSlotVoter(state ConfState, id uint64) bool {
	return slices.Contains(state.Voters, id) || slices.Contains(state.VotersOutgoing, id)
}
func hasSlotMajority(side []uint64, seen map[uint64]bool) bool {
	count := 0
	for _, id := range side {
		if seen[id] {
			count++
		}
	}
	return len(side) == 0 || count > len(side)/2
}

// The caller first verifies the complete manifest against its pinned digest.
func VerifySlotVote(receipt ActivationReceipt, manifest BaselineManifest, vote SlotVote) error {
	msg, err := slotStatement(receipt, vote.Member)
	if err != nil || len(vote.Signature) > baselineSignatureLimit {
		return ErrInvalid
	}
	for _, evidence := range manifest.Members {
		if evidence.MemberID == vote.Member {
			key, err := x509.ParsePKIXPublicKey(evidence.PublicKeyDER)
			if err != nil {
				return ErrInvalid
			}
			return verifyBaselineSignature(key, msg, vote.Signature)
		}
	}
	return ErrInvalid
}

// Version 2 of the activation frame publishes a certificate for the original
// v1 command. The nested command must be v1, limiting the nesting depth to one.
const slotPublicationVersion = 2

func encodeSlotPublication(command ActivationCommand) ([]byte, error) {
	proof := command.Proof
	command.Proof = nil
	if err := proof.Verify(command); err != nil {
		return nil, err
	}
	original, err := EncodeActivationCommand(command)
	if err != nil {
		return nil, err
	}
	receipt, err := EncodeActivationReceipt(proof.Receipt)
	if err != nil {
		return nil, err
	}
	body := &encoder{limit: MaxFileSize - controlHeaderSize}
	body.length(len(original))
	body.appendBytes(original)
	body.appendBytes(receipt)
	body.length(len(proof.Votes))
	for _, vote := range proof.Votes {
		body.fixed(vote.Member)
		body.length(len(vote.Signature))
		body.appendBytes(vote.Signature)
	}
	if body.err != nil {
		return nil, body.err
	}
	out := binary.BigEndian.AppendUint32([]byte{controlPrefix, controlMagic[0], controlMagic[1], slotPublicationVersion, byte(ControlActivate)}, uint32(body.Len())) // #nosec G115 -- encoder limit is MaxFileSize.
	return append(out, body.Bytes()...), nil
}

func parseSlotPublication(body []byte) (ActivationCommand, error) {
	var command ActivationCommand
	r := &decoder{Reader: bytes.NewReader(body)}
	size := r.count(1)
	if size < controlHeaderSize {
		return command, ErrInvalid
	}
	start := len(body) - r.Len()
	raw := body[start : start+int(size)]
	if raw[3] != controlVersion {
		return command, ErrInvalid
	}
	command, matched, err := ParseActivationCommand(raw)
	if !matched || err != nil {
		return command, ErrInvalid
	}
	r.Reader = bytes.NewReader(body[start+len(raw):])
	var receipt [activationReceiptSize]byte
	r.fixed(&receipt)
	proof := new(SlotProof)
	proof.Receipt, err = ParseActivationReceipt(receipt[:])
	if err != nil {
		return command, err
	}
	const voteHeaderSize = 8 + 4
	count := r.count(voteHeaderSize)
	if uint64(count) > uint64(len(command.Manifest.Members)) {
		return command, ErrInvalid
	}
	for range count {
		var vote SlotVote
		r.fixed(&vote.Member)
		vote.Signature = baselineBlob(r)
		proof.Votes = append(proof.Votes, vote)
	}
	if r.err != nil || r.Len() != 0 {
		return command, ErrInvalid
	}
	command.Proof = proof
	return command, proof.Verify(command)
}
