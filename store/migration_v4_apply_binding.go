package store

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// V4TransferBinding carries the ordered receipt preimages through Raft. The
// coordinator must verify the catalog decision independently before submission.
type V4TransferBinding struct {
	Decision                     V4PrepareDecision
	SourceReceipt, TargetReceipt []byte
}

func (d V4PrepareDecision) TransferBinding(source, target V4PreparedCut, floor, lock uint64) (V4TransferBinding, error) {
	if _, _, err := d.V4TransferHolds(source, target, floor, lock); err != nil {
		return V4TransferBinding{}, err
	}
	return V4TransferBinding{d, bytes.Clone(source.participant.raw), bytes.Clone(target.participant.raw)}, nil
}

func (b V4TransferBinding) participants(h *v4.JobHeader, lock uint64) (V4PreparedCut, V4PreparedCut, error) {
	var a, z V4PreparedCut
	d := b.Decision
	if h == nil || !d.Valid() || h.JobID != d.JobID || lock == 0 {
		return a, z, errV4ParticipantEvidence
	}
	key := v4ParticipantKey(d.JobID)
	if err := a.participant.read(key, b.SourceReceipt); err != nil {
		return a, z, err
	}
	if err := z.participant.read(key, b.TargetReceipt); err != nil {
		return a, z, err
	}
	digest, err := V4PreparedPairDigest(a, z, d.JobID, d.Attempt)
	if err != nil || digest != d.PairDigest || !d.matchesTransfer(a.participant.receipt.Prepare, z.participant.receipt.Prepare, h, lock) {
		return a, z, errors.Join(errV4ParticipantEvidence, err)
	}
	return a, z, nil
}

func (d V4PrepareDecision) matchesTransfer(p, q v4ParticipantPrepare, h *v4.JobHeader, lock uint64) bool {
	return d.matches(p.v4ParticipantFence) && confirmedV4TransferPair(p, q, lock) && p.matchesExport(h, d.Profile) &&
		q.ConfigurationIndex == h.TargetConfigurationIndex && bytes.Equal(q.Hold.Source.Lineage[:], h.TargetLineage) && bytes.Equal(q.Hold.MigrationV4HoldID(), h.TargetHoldID)
}

// VerifyIndexed checks the local half against the indexed batch. A remote
// receipt never substitutes for the local hold, membership, or activation.
func (b V4TransferBinding) VerifyIndexed(ctx context.Context, st RaftControlMetadataStore, id raftbootstrap.Identity, config, lock uint64, h *v4.JobHeader) error {
	source, target, err := b.participants(h, lock)
	if err != nil {
		return err
	}
	local := source.participant
	if id == b.Decision.Target {
		local = target.participant
	}
	p := local.receipt.Prepare
	if p.participantIdentity() != id || p.ConfigurationIndex != config {
		return errV4ParticipantEvidence
	}
	sc, ok := v4IndexedScope(ctx, st).(*raftEntryScope)
	if !ok {
		return ErrRaftControlScopeRequired
	}
	enabled, err := dedicatedV4ControlEnabled(ctx, st)
	if err != nil || !enabled {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	return local.verifyIndexed(ctx, sc, st)
}

func (p v4SnapshotParticipant) verifyIndexed(ctx context.Context, sc *raftEntryScope, st RaftControlMetadataStore) error {
	applied, err := v4ParticipantApplied(ctx)
	if err != nil {
		return err
	}
	rows, ok := st.(v4RecoveryRows)
	if !ok {
		return ErrNotSupported
	}
	sc.store.mtx.RLock()
	meta := pebbleSnapshotMetadata{AppliedIndex: applied, AppliedIndexPresent: true, MinRetainedTS: sc.store.minRetainedTS, PendingMinRetainedTS: sc.store.pendingMinRetainedTS}
	sc.store.mtx.RUnlock()
	pre := p.receipt.Prepare
	current, err := recoverV4Prepared(ctx, rows, pre.participantIdentity(), pre.JobID, pre.Activation, meta)
	if err != nil || !bytes.Equal(p.raw, current.participant.raw) {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	if pre.Role == v4SourceRole {
		return sc.store.verifyV4SourceOwner(sc.batch, p.receipt)
	}
	return nil
}
