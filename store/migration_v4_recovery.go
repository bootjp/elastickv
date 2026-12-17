package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// V4PreparedCut is a local observation, not a decision or promotion grant.
// The catalog must compare the pair digest against its replicated decision.
type V4PreparedCut struct {
	participant v4SnapshotParticipant
	sourceOwner v4SourceOwnerObservation
	transfer    map[string][]byte
}

type V4PreparedReader interface {
	ReadV4PreparedCut(context.Context, raftbootstrap.Identity, uint64) (V4PreparedCut, error)
}

type V4TerminalReader interface {
	ReadV4TerminalCut(context.Context, raftbootstrap.Identity, uint64, []uint64) (V4PreparedCut, error)
}

type v4PinnedMetadata struct {
	store *pebbleStore
	view  pebble.Reader
}

func (m v4PinnedMetadata) GetAt(ctx context.Context, key []byte, ts uint64) ([]byte, error) {
	if !bytes.Equal(key, MigrationConfigurationIndexKey()) {
		return nil, errV4ParticipantEvidence
	}
	return m.store.getAtFrom(ctx, m.view, key, ts, nil)
}

func (m v4PinnedMetadata) ReadRaftControlMetadata(ctx context.Context, key []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	body, err := m.store.readMigrationControl(m.view, string(key))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, ErrKeyNotFound
	}
	return body, err
}

// Read every local predicate from the same generation and sequence number.
// Do not retain a database lock or snapshot across the other group's read.
func (s *pebbleStore) ReadV4PreparedCut(ctx context.Context, id raftbootstrap.Identity, job uint64) (V4PreparedCut, error) {
	return s.readV4Cut(ctx, id, job, nil)
}

func (s *pebbleStore) ReadV4TerminalCut(ctx context.Context, id raftbootstrap.Identity, job uint64, brackets []uint64) (V4PreparedCut, error) {
	if len(brackets) == 0 {
		return V4PreparedCut{}, errV4ParticipantEvidence
	}
	return s.readV4Cut(ctx, id, job, brackets)
}

// The live DB passed full image validation on open or replacement. Verify
// activation and policy on this exact snapshot without copying unrelated jobs.
func (s *pebbleStore) liveV4Record(view *pebble.Snapshot, id raftbootstrap.Identity) (RouteActivationRecord, error) {
	r, err := s.routeRecord(view)
	if err != nil || r.Entry.Index == 0 || r.Entry.Group != id.Group || r.Entry.Lineage != id.Cluster {
		return RouteActivationRecord{}, errors.Join(errV4ParticipantEvidence, err)
	}
	applied, err := s.routeAppliedIndex(view)
	if err != nil {
		return RouteActivationRecord{}, err
	}
	if err := s.verifyRouteRecord(view, r, applied); err != nil {
		return RouteActivationRecord{}, err
	}
	if err := s.verifyReaderPolicies(view, r, applied); err != nil {
		return RouteActivationRecord{}, err
	}
	return r, nil
}

// CheckV4SplitActivation is a local veto, not an authorization to transfer.
func (s *pebbleStore) CheckV4SplitActivation(ctx context.Context, id raftbootstrap.Identity) (err error) {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if err := s.lockOpenDB(); err != nil {
		return err
	}
	defer s.dbMu.RUnlock()
	view := s.db.NewSnapshot()
	defer func() { err = errors.Join(err, view.Close()) }()
	record, err := s.liveV4Record(view, id)
	if err != nil || !record.DedicatedControl {
		return errors.Join(ErrNotSupported, err)
	}
	return errors.WithStack(ctx.Err())
}

func (s *pebbleStore) readV4Cut(ctx context.Context, id raftbootstrap.Identity, job uint64, brackets []uint64) (cut V4PreparedCut, err error) {
	if err := ctx.Err(); err != nil {
		return cut, errors.WithStack(err)
	}
	if err := s.lockOpenDB(); err != nil {
		return cut, err
	}
	defer s.dbMu.RUnlock()
	view := s.db.NewSnapshot()
	defer func() { err = errors.Join(err, view.Close()) }()
	record, err := s.liveV4Record(view, id)
	if err != nil {
		return cut, err
	}
	meta, err := readPebbleMetadata(formattedSnapshotMetadata{view, s.keys})
	if err != nil {
		return cut, err
	}
	cut, err = recoverV4Prepared(ctx, v4PinnedMetadata{s, view}, id, job, record.Entry, meta)
	if err != nil {
		return V4PreparedCut{}, err
	}
	cut.sourceOwner, err = s.readV4SourceOwner(view, cut.participant.receipt)
	if err != nil {
		return V4PreparedCut{}, err
	}
	if len(brackets) > 0 {
		if !record.DedicatedControl {
			return V4PreparedCut{}, errV4ParticipantEvidence
		}
		cut.transfer, err = s.readV4TransferRows(ctx, view, job, cut.participant.receipt.Prepare.Role, brackets)
		if err != nil {
			return V4PreparedCut{}, err
		}
	}
	return cut, nil
}

type v4RecoveryRows interface {
	RaftControlMetadataReader
	MVCCPointReader
}

func recoverV4Prepared(ctx context.Context, rows v4RecoveryRows, id raftbootstrap.Identity, job uint64, activation MVCCActivation, meta pebbleSnapshotMetadata) (V4PreparedCut, error) {
	var p v4SnapshotParticipant
	if !meta.AppliedIndexPresent {
		return V4PreparedCut{}, errV4ParticipantEvidence
	}
	key := v4ParticipantKey(job)
	raw, err := rows.ReadRaftControlMetadata(ctx, key)
	if err != nil {
		return V4PreparedCut{}, errors.Join(errV4ParticipantEvidence, err)
	}
	if err := p.read(key, raw); err != nil {
		return V4PreparedCut{}, err
	}
	if !p.receipt.matchesParticipant(id, job) || p.receipt.Prepare.Activation != activation {
		return V4PreparedCut{}, errV4ParticipantEvidence
	}
	budget, err := rows.ReadRaftControlMetadata(ctx, []byte(v4ControlBudgetKey))
	if err != nil {
		return V4PreparedCut{}, errors.Join(errV4ParticipantEvidence, err)
	}
	if err := p.readBudget(budget); err != nil {
		return V4PreparedCut{}, err
	}
	marks := MVCCHistoryWatermarks{Pending: meta.PendingMinRetainedTS, Committed: meta.MinRetainedTS}
	if err := p.verify(ctx, rows, meta.AppliedIndex, marks); err != nil {
		return V4PreparedCut{}, err
	}
	if err := p.checkRecoveryConfiguration(ctx, rows, id, meta.AppliedIndex); err != nil {
		return V4PreparedCut{}, err
	}
	return V4PreparedCut{participant: p}, nil
}

func (p v4SnapshotParticipant) checkRecoveryConfiguration(ctx context.Context, rows v4RecoveryRows, id raftbootstrap.Identity, applied uint64) error {
	if err := checkV4ConfigurationIndex(ctx, rows, p.receipt.Prepare.ConfigurationIndex); err != nil {
		return err
	}
	return checkV4ParticipantRoster(ctx, rows, id, applied, p.receipt.Prepare.Roster)
}

// V4PreparedPairDigest binds both ordered receipts, including their independent
// Raft indices and hold identities. Never compare Raft indices across groups.
func V4PreparedPairDigest(source, target V4PreparedCut, job uint64, attempt [32]byte) ([32]byte, error) {
	a, b := source.participant, target.participant
	x, y := a.receipt.Prepare, b.receipt.Prepare
	if x.Role != v4SourceRole || y.Role != v4TargetRole || x.JobID != job || x.Attempt != attempt || x.Hold.Floor != y.Hold.Floor {
		return [32]byte{}, errV4ParticipantEvidence
	}
	left, err := json.Marshal(x.v4ParticipantFence)
	if err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	right, err := json.Marshal(y.v4ParticipantFence)
	if err != nil || !bytes.Equal(left, right) {
		return [32]byte{}, errors.Join(errV4ParticipantEvidence, err)
	}
	h := sha256.New()
	h.Write([]byte("elastickv/migration/v4/prepare-pair\x00"))
	for _, raw := range [][]byte{a.raw, b.raw} {
		d := sha256.Sum256(raw)
		h.Write(d[:])
	}
	return [32]byte(h.Sum(nil)), nil
}

// V4PrepareDecision is the binding expected from the committed catalog.
// A pair digest alone is not sufficient: the current job and fenced route
// must still match the decision. This is not an RPC input or a cutover grant.
type V4PrepareDecision struct {
	ChildStart, ChildEnd                               []byte
	JobID, CatalogVersion, ParentRouteID, ChildRouteID uint64
	Source, Target                                     raftbootstrap.Identity
	Attempt, PairDigest, ChildHash, Manifest           [32]byte
	OwnershipGeneration                                string
	Cut                                                uint64
	Profile                                            MigrationV4PageLimits
}

// V4DecisionFromCuts derives the catalog candidate from two independently
// verified receipts, never from a remote caller's claimed pair digest.
func V4DecisionFromCuts(source, target V4PreparedCut, job uint64, attempt [32]byte) (V4PrepareDecision, error) {
	digest, err := V4PreparedPairDigest(source, target, job, attempt)
	if err != nil {
		return V4PrepareDecision{}, err
	}
	f := source.participant.receipt.Prepare.v4ParticipantFence
	return V4PrepareDecision{
		JobID: job, Attempt: attempt, PairDigest: digest, CatalogVersion: f.CatalogVersion,
		ParentRouteID: f.ParentRouteID, ChildRouteID: f.ChildRouteID, ChildHash: f.ChildHash,
		ChildStart: bytes.Clone(f.ChildStart), ChildEnd: bytes.Clone(f.ChildEnd),
		Source: f.Source, Target: f.Target, Manifest: f.Manifest,
		OwnershipGeneration: f.OwnershipGeneration, Cut: f.Cut, Profile: f.Profile,
	}, nil
}

func (d V4PrepareDecision) Valid() bool {
	f := v4ParticipantFence{
		JobID: d.JobID, Attempt: d.Attempt, CatalogVersion: d.CatalogVersion,
		ParentRouteID: d.ParentRouteID, ChildRouteID: d.ChildRouteID, ChildHash: d.ChildHash,
		ChildStart: d.ChildStart, ChildEnd: d.ChildEnd, Source: d.Source, Target: d.Target,
		Manifest: d.Manifest, OwnershipGeneration: d.OwnershipGeneration, Cut: d.Cut, Profile: d.Profile,
	}
	return f.valid() && d.PairDigest != [32]byte{} && d.Cut != 0
}

// RecoverV4Holds reopens each participant independently, without spanning
// a remote read with a local snapshot. Only return holds from the exact
// prepared pair. The caller must revalidate the catalog at publication.
func (d V4PrepareDecision) RecoverV4Holds(ctx context.Context, source, target V4PreparedReader) (MVCCHistoryHold, MVCCHistoryHold, error) {
	var empty MVCCHistoryHold
	if source == nil || target == nil || !d.Valid() {
		return empty, empty, errV4ParticipantEvidence
	}
	a, err := source.ReadV4PreparedCut(ctx, d.Source, d.JobID)
	if err != nil {
		return empty, empty, errors.Wrap(err, "recover source prepare")
	}
	b, err := target.ReadV4PreparedCut(ctx, d.Target, d.JobID)
	if err != nil {
		return empty, empty, errors.Wrap(err, "recover target prepare")
	}
	digest, err := V4PreparedPairDigest(a, b, d.JobID, d.Attempt)
	if err != nil || digest != d.PairDigest || !d.matches(a.participant.receipt.Prepare.v4ParticipantFence) {
		return empty, empty, errors.Join(errV4ParticipantEvidence, err)
	}
	if err := ctx.Err(); err != nil {
		return empty, empty, errors.WithStack(err)
	}
	return a.recoveredHold(), b.recoveredHold(), nil
}

func (d V4PrepareDecision) matchesRange(f v4ParticipantFence) bool {
	return d.ParentRouteID == f.ParentRouteID && d.ChildRouteID == f.ChildRouteID && d.ChildHash == f.ChildHash &&
		bytes.Equal(d.ChildStart, f.ChildStart) && bytes.Equal(d.ChildEnd, f.ChildEnd) && (d.ChildEnd == nil) == (f.ChildEnd == nil)
}

func (d V4PrepareDecision) matches(f v4ParticipantFence) bool {
	return d.matchesRange(f) && d.Source == f.Source && d.Target == f.Target && d.CatalogVersion == f.CatalogVersion &&
		d.Manifest == f.Manifest && d.OwnershipGeneration == f.OwnershipGeneration && d.Cut == f.Cut && d.Profile == f.Profile
}

func (c V4PreparedCut) recoveredHold() MVCCHistoryHold {
	h := c.participant.receipt.Prepare.Hold
	h.Start, h.End = bytes.Clone(h.Start), bytes.Clone(h.End)
	return h
}

// VerifyV4SourcePartition checks the decision's source fence and the write
// floor of the owner observed in this cut. The caller must verify PairDigest
// against both receipts separately.
func (c V4PreparedCut) VerifyV4SourcePartition(d V4PrepareDecision, minWriteTSExclusive uint64) error {
	p := c.participant.receipt.Prepare
	if !c.sourceOwner.present || c.sourceOwner.minWriteTSExclusive != minWriteTSExclusive ||
		p.Role != v4SourceRole || !d.Valid() || p.JobID != d.JobID || p.Attempt != d.Attempt || !d.matches(p.v4ParticipantFence) {
		return errV4ParticipantEvidence
	}
	return nil
}
