package etcd

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"os"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

const mvccSenderCutoverFile = "mvcc-sender-cutover.v1"

type mvccSenderCutover struct {
	Group     uint64
	Lineage   [16]byte
	Member    uint64
	Index     uint64
	Signature []byte
}

func senderCutoverStatement(record mvccSenderCutover) ([]byte, error) {
	record.Signature = nil
	body, err := json.Marshal(record)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return append([]byte("elastickv/mvcc/sender-cutover/v1\x00"), body...), nil
}

// The first new-code startup records its recovered FSM frontier before any
// configuration replay. An enrollment after this frontier must have the new
// add identity; absence is not evidence that it belongs to a legacy cohort.
func (e *Engine) openMVCCSenderCutover(ctx context.Context, j *mvccWALJournal, recovered uint64) error {
	if e.peerMVCCAuth == nil || e.UsesProtectedMembership() || j == nil {
		return nil
	}
	record, err := e.loadOrCreateMVCCSenderCutover(ctx, j, recovered)
	if err != nil {
		return err
	}
	if err := e.verifyMVCCSenderCutover(record, j.current.Boundary.Commit); err != nil {
		return err
	}
	record, err = e.advanceMVCCSenderCutover(j, record)
	if err != nil {
		return err
	}
	e.mvccSenderCutover.Store(&record)
	return nil
}

func (e *Engine) advanceMVCCSenderCutover(j *mvccWALJournal, record mvccSenderCutover) (mvccSenderCutover, error) {
	if j.received != nil && importedMVCCLearnerAdd(j, j.received.Next.Boundary.SnapshotIndex) &&
		j.received.Next.Boundary.SnapshotIndex > record.Index {
		// The exchanged, authenticated snapshot can carry enrollments whose
		// original add entry was compacted by an older FSM. Its selected WAL
		// and FSM generation is the new local cutover frontier.
		record.Index = j.received.Next.Boundary.SnapshotIndex
		statement, err := senderCutoverStatement(record)
		if err != nil {
			return record, err
		}
		record.Signature = ed25519.Sign(e.peerMVCCAuth.key, statement)
		if err := writeMVCCWALJournalRecord(j.dir, mvccSenderCutoverFile, record); err != nil {
			return record, err
		}
	}
	return record, nil
}

func (e *Engine) refreshMVCCSenderCutoverAfterSnapshot(ctx context.Context) error {
	if e.mvccSenderCutover.Load() == nil {
		return nil
	}
	native, ok := e.persist.(*nativeRaftStorage)
	if !ok || native.mvccJournal == nil {
		return nil
	}
	j := native.mvccJournal
	if _, err := j.recoverReceivedSnapshot(ctx); err != nil {
		return err
	}
	return e.openMVCCSenderCutover(ctx, j, e.applied)
}

func (e *Engine) loadOrCreateMVCCSenderCutover(ctx context.Context, j *mvccWALJournal, recovered uint64) (mvccSenderCutover, error) {
	var record mvccSenderCutover
	err := readMVCCWALJournalRecord(j.dir, mvccSenderCutoverFile, &record)
	if err == nil {
		return record, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return record, err
	}
	if err := e.checkFirstSenderCutover(ctx, j); err != nil {
		return record, err
	}
	record = mvccSenderCutover{Group: e.peerMVCCAuth.group, Lineage: e.peerMVCCAuth.lineage,
		Member: e.nodeID, Index: recovered}
	statement, err := senderCutoverStatement(record)
	if err != nil {
		return record, err
	}
	record.Signature = ed25519.Sign(e.peerMVCCAuth.key, statement)
	return record, writeMVCCWALJournalRecord(j.dir, mvccSenderCutoverFile, record)
}

func (e *Engine) verifyMVCCSenderCutover(record mvccSenderCutover, commit uint64) error {
	statement, err := senderCutoverStatement(record)
	if err != nil {
		return err
	}
	if !ed25519.Verify(e.peerMVCCAuth.peers[e.nodeID], statement, record.Signature) ||
		record.Group != e.peerMVCCAuth.group || record.Lineage != e.peerMVCCAuth.lineage ||
		record.Member != e.nodeID || record.Index > commit {
		return errors.Wrap(errMVCCPromotionCertificate, "sender cutover is not bound to recovered WAL and FSM")
	}
	return nil
}

func (e *Engine) checkFirstSenderCutover(ctx context.Context, j *mvccWALJournal) error {
	fsm, ok := e.fsm.(raftengine.MVCCLearnerPromotionStateMachine)
	if !ok {
		return errors.WithStack(errMVCCPromotionCertificate)
	}
	participants, ok := e.fsm.(interface {
		MVCCPeerParticipations(context.Context) ([]raftengine.LearnerSnapshotRequest, error)
	})
	if !ok {
		return errors.WithStack(errMVCCPromotionCertificate)
	}
	requests, err := participants.MVCCPeerParticipations(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	for _, request := range requests {
		add, found, err := fsm.MVCCLearnerAddIdentity(ctx, request.Peer)
		if err != nil {
			return errors.WithStack(err)
		}
		if found && !importedMVCCLearnerAdd(j, add.Index) {
			return errors.Wrap(errMVCCPromotionCertificate, "missing sender cutover for a receipt-format enrollment")
		}
	}
	return nil
}

func importedMVCCLearnerAdd(j *mvccWALJournal, index uint64) bool {
	return j.received != nil && j.current.Binding.valid() && j.received.Next.Binding == j.current.Binding &&
		index <= j.received.Next.Boundary.SnapshotIndex
}

func (e *Engine) legacyMVCCSender(request raftengine.LearnerSnapshotRequest) bool {
	cutover := e.mvccSenderCutover.Load()
	return cutover != nil && cutover.Group == request.Group && cutover.Lineage == request.Lineage &&
		request.AddedIndex != 0 && request.AddedIndex <= cutover.Index
}
