package kv

import (
	"context"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// BootstrapPolicyMetadataKey is the protected, identity-scoped FSM policy key.
// It is not a filesystem policy-cache key or an ordinary MVCC key.
func BootstrapPolicyMetadataKey(identity raftbootstrap.Identity) ([]byte, error) {
	if identity.Cluster == (raftbootstrap.UUID{}) {
		return nil, errors.WithStack(raftbootstrap.ErrInvalid)
	}
	key := append([]byte("P/"), identity.Cluster[:]...)
	return binary.BigEndian.AppendUint64(key, identity.Group), nil
}

type BootstrapMetadataReader interface {
	ReadRaftControlMetadata(context.Context, []byte) ([]byte, error)
}

type durableBootstrapIndex interface {
	LastAppliedIndex() (uint64, bool, error)
}

// ValidateRecoveredActivationReceipt checks the immutable activation result
// against the verified preparation, even after later changes to live policy.
func ValidateRecoveredActivationReceipt(ctx context.Context, metadata BootstrapMetadataReader, prepared PreparedBootstrapActivation, index uint64, committed raftbootstrap.EntryIdentity) error {
	probe := prepared.Probe
	if index <= probe.CommitIndex || !matchesActivationIndex(committed, probe.Identity, index) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	initial, err := initialActivationPolicy(probe.BaselineContext, index)
	if err != nil {
		return err
	}
	digest, err := raftbootstrap.PolicyDigest(initial)
	if err != nil {
		return errors.WithStack(err)
	}
	prefix, err := bootstrapActivationMetadataKey(store.RaftControlReceiptKeyPrefix, probe.Identity)
	if err != nil {
		return err
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, binary.BigEndian.AppendUint64(prefix, index))
	if err != nil {
		return errors.Wrap(err, "read activation receipt")
	}
	receipt, err := raftbootstrap.ParseActivationReceipt(raw)
	if err != nil {
		return errors.Wrap(err, "decode activation receipt")
	}
	if receipt.Entry != committed ||
		!recoveredReceiptMatchesPreparation(receipt, prepared, digest, initial.BaselineDigest) {
		return errors.Wrap(raftbootstrap.ErrInconsistent, "activation receipt differs from recovered preparation")
	}
	return nil
}

func recoveredReceiptMatchesPreparation(receipt raftbootstrap.ActivationReceipt, prepared PreparedBootstrapActivation, policyDigest, baselineDigest raftbootstrap.Digest) bool {
	return receipt.Verdict == raftbootstrap.ActivationReceiptApplied && receipt.ManifestDigest == prepared.ManifestDigest &&
		receipt.OperationID == prepared.Probe.OperationID && receipt.PolicyDigest == policyDigest &&
		receipt.Witness.ConfigurationIndex == prepared.Probe.Configuration.Index && receipt.Witness.ConfigurationDigest == baselineDigest
}

// LoadAppliedBootstrapPolicy must run inside the native startup owner's
// post-replay admission callback, before concurrent applies/background writers.
// applied comes from verified native recovery, never a caller RPC or local cache.
// This reads the FSM projection; the caller still owes native WAL identity,
// configuration/manifest and transition-journal reconciliation.
func LoadAppliedBootstrapPolicy(ctx context.Context, st store.MVCCStore, identity raftbootstrap.Identity, applied uint64) (raftbootstrap.PolicyRecord, error) {
	reader, ok := st.(raftengine.ReceivedSnapshotReader)
	if !ok {
		return raftbootstrap.PolicyRecord{}, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return LoadAppliedBootstrapPolicyFrom(ctx, reader, identity, applied)
}

func LoadAppliedBootstrapPolicyFrom(ctx context.Context, reader raftengine.ReceivedSnapshotReader, identity raftbootstrap.Identity, applied uint64) (raftbootstrap.PolicyRecord, error) {
	var zero raftbootstrap.PolicyRecord
	if applied == 0 {
		return zero, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if err := verifyBootstrapAppliedIndex(reader, applied); err != nil {
		return zero, err
	}
	policy, err := readAppliedBootstrapPolicy(ctx, reader, identity, applied)
	if err != nil {
		return zero, err
	}
	if err := verifyBootstrapAppliedIndex(reader, applied); err != nil {
		return zero, err
	}
	return policy, nil
}

// readAppliedBootstrapPolicy also serves apply, where ctx reads the indexed
// batch and applied is the boundary strictly before the NEW protected entry.
func readAppliedBootstrapPolicy(ctx context.Context, metadata BootstrapMetadataReader, identity raftbootstrap.Identity, applied uint64) (raftbootstrap.PolicyRecord, error) {
	var zero raftbootstrap.PolicyRecord
	key, err := BootstrapPolicyMetadataKey(identity)
	if err != nil {
		return zero, err
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, key)
	if err != nil {
		return zero, errors.Wrap(err, "read applied bootstrap policy")
	}
	policy, err := raftbootstrap.ParsePolicyRecord(raw)
	if err != nil {
		return zero, errors.Wrap(err, "decode applied bootstrap policy")
	}
	if policy.Identity != identity || !bootstrapPolicyWithinApplied(policy, applied) {
		return zero, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return policy, nil
}

func verifyBootstrapAppliedIndex(st durableBootstrapIndex, applied uint64) error {
	index, known, err := st.LastAppliedIndex()
	if err != nil {
		return errors.WithStack(err)
	}
	if !known || index != applied {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return nil
}

func bootstrapPolicyWithinApplied(policy raftbootstrap.PolicyRecord, applied uint64) bool {
	if policy.ActivationIndex == applied && policy.Generation != 1 {
		return false
	}
	if policy.ActivationIndex > applied || policy.LastConfigurationIndex > applied {
		return false
	}
	if policy.Reservation != nil && policy.Reservation.ID.ReserveIndex > applied {
		return false
	}
	for _, operation := range policy.TerminalOperations {
		if operation.ID.ReserveIndex > applied {
			return false
		}
	}
	return true
}

func ValidateInitialActivationPolicy(baseline raftbootstrap.BaselineContext, policy raftbootstrap.PolicyRecord) error {
	initial, err := initialActivationPolicy(baseline, policy.ActivationIndex)
	if err != nil {
		return err
	}
	want, err := raftbootstrap.PolicyDigest(initial)
	if err != nil {
		return errors.WithStack(err)
	}
	got, err := raftbootstrap.PolicyDigest(policy)
	if err != nil || got != want {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}

func matchesActivationIndex(entry raftbootstrap.EntryIdentity, id raftbootstrap.Identity, index uint64) bool {
	return entry.Index == index && entry.Cluster == id.Cluster && entry.Group == id.Group
}
