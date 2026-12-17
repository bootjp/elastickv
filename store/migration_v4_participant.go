package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"unicode/utf8"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
)

const v4ParticipantPrefix = RaftControlReceiptKeyPrefix + "migration/v4/participant/"
const v4SourceRole, v4TargetRole = "source", "target"

var errV4ParticipantEvidence = errors.New("store: missing or inconsistent V4 participant prepare evidence")
var errV4ParticipantConflict = errors.New("store: V4 participant job already prepared with another binding")

func isV4ParticipantKey(key []byte) bool {
	return len(key) == len(v4ParticipantPrefix)+8 && bytes.HasPrefix(key, []byte(v4ParticipantPrefix))
}

// One unresolved slot per job on this participant. The attempt is in its
// immutable value: changing the attempt or role cannot select a vacant slot.
func v4ParticipantKey(job uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(v4ParticipantPrefix), job)
}

type v4ParticipantFence struct {
	JobID, CatalogVersion, ParentRouteID, ChildRouteID uint64
	Source, Target                                     raftbootstrap.Identity
	Attempt, ChildHash, Manifest                       [32]byte
	ChildStart, ChildEnd                               []byte
	OwnershipGeneration                                string
	Cut                                                uint64
	Profile                                            MigrationV4PageLimits
	// Set only by replicated fence evidence. Legacy receipts remain readable
	// but cannot authorize transfer without an explicit lock bracket.
	DrainedBracketID uint64 `json:",omitempty"`
}

type v4ParticipantPrepare struct {
	v4ParticipantFence
	Role               string // source or target
	ConfigurationIndex uint64
	Roster             raftbootstrap.Digest
	Activation         MVCCActivation // the V4 activation entry, including term and digest
	Hold               MVCCHistoryHold
	ConfirmationIndex  uint64 `json:",omitempty"`
}

type v4ParticipantReceipt struct {
	Index   uint64
	Prepare v4ParticipantPrepare
}

// The resolver must read the preceding replicated activation, stable native
// configuration, drained child fence and this participant's confirmed hold
// for that fence (source route or target job-private range). It has no
// production implementation. A logical MVCC activation or V3 ownership
// record alone cannot supply this evidence.
type v4ParticipantEvidence struct {
	Fence         v4ParticipantFence
	Local         raftbootstrap.Identity
	Configuration raftbootstrap.Configuration
	Activation    MVCCActivation
	ConfirmedHold MVCCHistoryHold
	// Roster attested at hold confirmation, independent of the current
	// stable configuration read by the resolver.
	ConfirmedRoster raftbootstrap.Digest
	Capacity        v4ParticipantCapacity
}

// Part of the preceding replicated fence evidence, never a PREPARE argument.
// Each authenticated member reserves an upper bound on its entire control
// section at this cut, excluding the fixed header and replacement ledger.
// Bytes includes keys, values and per-record framing. A member must cover
// the evidence itself, outstanding reservations and all growth outside the
// ledger until replacement by another certified bound. A point-in-time
// measurement without an enforced growth fence cannot establish this bound.
// No production resolver or reservation producer exists.
type v4ParticipantCapacity struct {
	Applied uint64
	Roster  raftbootstrap.Digest
	Members map[uint64]v4ControlUsage
}

type v4ControlUsage struct {
	Records, Bytes int64
}

func (e v4ParticipantEvidence) receiptBudget(applied uint64, key, receipt []byte) (v4ControlBudget, error) {
	b := newV4ControlBudget()
	c := e.Capacity
	if c.Applied != applied || c.Roster != e.ConfirmedRoster || len(c.Members) != len(e.Configuration.Members) {
		return b, ErrInvalidExportBudget
	}
	var worst v4ControlUsage
	for _, member := range e.Configuration.Members {
		u, ok := c.Members[member.ID]
		// At least the confirmed hold and policy must exist.
		if !ok || u.Records < 2 || u.Records > u.Bytes/(v4ControlFieldPairBytes+1) {
			return b, ErrInvalidExportBudget
		}
		worst.Records = max(worst.Records, u.Records)
		worst.Bytes = max(worst.Bytes, u.Bytes)
	}
	b.add(len(key), len(receipt))
	b.add(len(v4ControlBudgetKey), v4ControlBudgetBytes)
	if worst.Records > b.records || worst.Bytes > b.remainingBytes {
		return b, ErrInvalidExportBudget
	}
	b.records -= worst.Records
	b.remainingBytes -= worst.Bytes
	b.certified = true
	return b, nil
}

type v4ParticipantStore interface {
	RaftEntryApplier
	RaftControlMetadataReader
	MVCCPointReader
	// Immutable serving identity, supplied independently of restored FSM state.
	v4ParticipantIdentity() raftbootstrap.Identity
	readV4ParticipantEvidence(context.Context, uint64) (v4ParticipantEvidence, error)
	ReadMVCCHistoryHold(context.Context) (MVCCHistoryHold, MVCCHistoryWatermarks, bool, error)
}

func (p v4ParticipantFence) valid() bool {
	return p.JobID != 0 && p.CatalogVersion != 0 && p.Attempt != [32]byte{} && p.Manifest != [32]byte{} &&
		p.ChildHash != [32]byte{} && p.validParticipants() && p.validRoute() && p.Profile.valid()
}

func (p v4ParticipantFence) validParticipants() bool {
	return p.Source.Group != 0 && p.Target.Group != 0 && p.Source.Group != p.Target.Group &&
		p.Source.Cluster != (raftbootstrap.UUID{}) && p.Target.Cluster != (raftbootstrap.UUID{})
}

func (p v4ParticipantFence) validRoute() bool {
	return p.ParentRouteID != 0 && p.ChildRouteID != 0 && p.ParentRouteID != p.ChildRouteID &&
		len(p.ChildStart) != 0 && (p.ChildEnd == nil || bytes.Compare(p.ChildStart, p.ChildEnd) < 0) &&
		len(p.OwnershipGeneration) >= 16 && len(p.OwnershipGeneration) <= 128 && utf8.ValidString(p.OwnershipGeneration)
}

func (p v4ParticipantPrepare) participantIdentity() raftbootstrap.Identity {
	switch p.Role {
	case v4SourceRole:
		return p.Source
	case v4TargetRole:
		return p.Target
	default:
		return raftbootstrap.Identity{}
	}
}

func (p v4ParticipantPrepare) validAt(applied uint64) bool {
	group := p.participantIdentity()
	return group != (raftbootstrap.Identity{}) && p.valid() && p.matchesHoldRange() &&
		p.Activation.valid() && p.Activation.Group == group.Group && p.Activation.Lineage == group.Cluster &&
		p.Activation.ConfigurationIndex <= p.ConfigurationIndex && p.Activation.Index < p.Hold.PrepareIndex &&
		p.validRetainedCut(applied, group.Group) && p.validConfirmationIndex(applied)
}

func (p v4ParticipantPrepare) validConfirmationIndex(applied uint64) bool {
	return p.ConfirmationIndex == 0 || (p.ConfirmationIndex > p.Hold.PrepareIndex && p.ConfirmationIndex <= applied)
}

func (p v4ParticipantPrepare) matchesHoldRange() bool {
	start, end := p.ChildStart, p.ChildEnd
	if p.Role == v4TargetRole {
		start = append(binary.BigEndian.AppendUint64([]byte(stagingNamespace), p.JobID), '|')
		end = PrefixScanEnd(start)
	}
	return bytes.Equal(p.Hold.Start, start) && bytes.Equal(p.Hold.End, end) && (p.Hold.End == nil) == (end == nil)
}

func (p v4ParticipantPrepare) validCapture(group uint64) bool {
	capture := p.Hold.Source
	// A source capture must already exist when its Raft log prepares the
	// hold. A target prepare index cannot order an entry in the source log.
	return validMigrationCaptureIdentity(capture) && capture.JobID == p.JobID && capture.SourceGroupID == group &&
		(p.Role != v4SourceRole || capture.Index < p.Hold.PrepareIndex)
}

func (p v4ParticipantPrepare) validRetainedCut(applied, group uint64) bool {
	return p.Roster != (raftbootstrap.Digest{}) && p.validCapture(group) && p.Hold.valid() &&
		p.Hold.ConfigurationIndex == p.ConfigurationIndex && p.Hold.PrepareIndex < applied && p.Hold.Floor != 0 && p.Hold.Floor <= p.Cut
}

func confirmedV4Prepare(ctx context.Context, st v4ParticipantStore, e v4ParticipantEvidence, job, applied uint64) (v4ParticipantPrepare, error) {
	if e.Local != st.v4ParticipantIdentity() {
		return v4ParticipantPrepare{}, errV4ParticipantEvidence
	}
	if err := e.checkConfiguration(ctx, st, applied); err != nil {
		return v4ParticipantPrepare{}, err
	}
	hold, marks, present, err := st.ReadMVCCHistoryHold(ctx)
	if err != nil {
		return v4ParticipantPrepare{}, errors.WithStack(err)
	}
	if !present || !e.matchesConfirmedHold(hold, marks) {
		return v4ParticipantPrepare{}, errV4ParticipantEvidence
	}
	p := v4ParticipantPrepare{v4ParticipantFence: e.Fence, ConfigurationIndex: e.Configuration.Index, Roster: e.ConfirmedRoster, Activation: e.Activation, Hold: hold, Role: e.role()}
	if p.JobID != job || !p.validAt(applied) {
		return v4ParticipantPrepare{}, errV4ParticipantEvidence
	}
	if err := p.bindConfirmation(ctx, st, applied); err != nil {
		return v4ParticipantPrepare{}, err
	}
	return p, checkV4RetainedHold(ctx, st, hold, applied)
}

// A confirmed hold permits an explicit replicated deletion of its floor
// anchor. Release and replica-local rechecks never undo that deletion.
func checkV4RetainedHold(ctx context.Context, st RaftControlMetadataReader, hold MVCCHistoryHold, applied uint64) error {
	raw, err := st.ReadRaftControlMetadata(ctx, mvccHistoryReclamationKey)
	if errors.Is(err, ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	states, err := decodeMVCCReclamations(raw, applied)
	if err != nil {
		return err
	}
	for _, state := range states {
		if state.Hold.samePreparation(hold) {
			return errV4ParticipantEvidence
		}
	}
	return nil
}

func (e v4ParticipantEvidence) role() string {
	switch e.Local {
	case e.Fence.Source:
		return v4SourceRole
	case e.Fence.Target:
		return v4TargetRole
	}
	return ""
}

func (e v4ParticipantEvidence) matchesConfirmedHold(hold MVCCHistoryHold, marks MVCCHistoryWatermarks) bool {
	return hold.samePreparation(e.ConfirmedHold) && hold.Floor == e.ConfirmedHold.Floor &&
		marks.Pending == 0 && marks.Committed == hold.Floor
}

func checkV4Activation(ctx context.Context, st RaftControlMetadataReader, expected MVCCActivation) error {
	raw, err := st.ReadRaftControlMetadata(ctx, []byte(migrationMarker))
	if err != nil {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	record, err := DecodeRouteActivationRecord(raw)
	if err != nil || record.Entry != expected {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	return nil
}

func (e v4ParticipantEvidence) checkConfiguration(ctx context.Context, st v4ParticipantStore, applied uint64) error {
	if err := checkV4Activation(ctx, st, e.Activation); err != nil {
		return err
	}
	c := e.Configuration
	if !stableV4Configuration(c.State) {
		return errV4ParticipantEvidence
	}
	roster, err := raftbootstrap.ConfigurationDigest(c)
	if err != nil || roster != e.ConfirmedRoster {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	if err := checkV4ParticipantRoster(ctx, st, e.Local, applied, roster); err != nil {
		return err
	}
	return checkV4ConfigurationIndex(ctx, st, c.Index)
}

func checkV4ConfigurationIndex(ctx context.Context, st MVCCPointReader, expected uint64) error {
	key := MigrationConfigurationIndexKey()
	raw, err := st.GetAt(WithInternalControlRead(ctx, key), key, math.MaxUint64)
	if errors.Is(err, ErrKeyNotFound) {
		return errV4ParticipantEvidence
	}
	if err != nil {
		return errors.WithStack(err)
	}
	index, err := DecodeMigrationConfigurationIndex(raw)
	if err != nil || index != expected {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	return nil
}

// Cross-check the native roster against the independently applied FSM policy.
// A pending membership change cannot establish a stable prepare boundary.
func checkV4ParticipantRoster(ctx context.Context, st RaftControlMetadataReader, id raftbootstrap.Identity, applied uint64, roster raftbootstrap.Digest) error {
	cfg, err := readV4Configuration(ctx, st, id, applied)
	if err != nil {
		return err
	}
	digest, err := raftbootstrap.ConfigurationDigest(cfg)
	if err != nil || digest != roster {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	return nil
}

func readV4Configuration(ctx context.Context, st RaftControlMetadataReader, id raftbootstrap.Identity, applied uint64) (raftbootstrap.Configuration, error) {
	key, err := raftbootstrap.PolicyMetadataKey(id)
	if err != nil {
		return raftbootstrap.Configuration{}, errors.WithStack(err)
	}
	raw, err := st.ReadRaftControlMetadata(ctx, key)
	if err != nil {
		return raftbootstrap.Configuration{}, errors.WithStack(err)
	}
	policy, err := ParseMigrationReaderPolicy(raw)
	if err != nil {
		return raftbootstrap.Configuration{}, err
	}
	if policy.Version != raftbootstrap.PolicyRouteVersion || policy.Identity != id || !policy.WithinApplied(applied) || policy.Reservation != nil {
		return raftbootstrap.Configuration{}, errV4ParticipantEvidence
	}
	if !stableV4Configuration(policy.Configuration.State) {
		return raftbootstrap.Configuration{}, errV4ParticipantEvidence
	}
	return policy.Configuration, nil
}

func stableV4Configuration(state raftbootstrap.ConfState) bool {
	return len(state.Voters) != 0 && len(state.VotersOutgoing) == 0 && len(state.LearnersNext) == 0 && !state.AutoLeave
}

// Own the whole entry. No caller can stage the evidence in the same batch,
// append data after prepare, or receive a receipt before a successful sync.
func applyV4ParticipantPrepare(ctx context.Context, st v4ParticipantStore, index uint64, request v4ParticipantPrepare) ([]byte, error) {
	if index == 0 || ctx.Value(memoryEntryKey{}) != nil || ctx.Value(raftEntryScopeKey{}) != nil {
		return nil, ErrRaftControlScopeRequired
	}
	var receipt []byte
	var conflict bool
	err := st.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
		applied, err := v4ParticipantApplied(tx)
		if err != nil {
			return err
		}
		key := v4ParticipantKey(request.JobID)
		raw, err := st.ReadRaftControlMetadata(tx, key)
		if err == nil {
			receipt = raw // historical result only, never current decision authority
			conflict, err = retryV4ParticipantPrepare(tx, st, index, applied, raw, request)
			return err
		}
		if !errors.Is(err, ErrKeyNotFound) {
			return err
		}
		receipt, err = prepareNewV4Participant(tx, st, index, applied, key, request)
		return err
	})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if conflict {
		return nil, errV4ParticipantConflict
	}
	return receipt, nil
}

func prepareNewV4Participant(tx context.Context, st v4ParticipantStore, index, applied uint64, key []byte, request v4ParticipantPrepare) ([]byte, error) {
	if index <= applied || !request.validAt(applied) {
		return nil, errV4ParticipantEvidence
	}
	e, err := st.readV4ParticipantEvidence(tx, request.JobID)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	expected, err := confirmedV4Prepare(tx, st, e, request.JobID, applied)
	if err != nil {
		return nil, err
	}
	receipt, err := expected.receiptFor(index, request)
	if err != nil {
		return nil, err
	}
	budget, err := e.participantBudget(tx, st, index, applied, key, receipt)
	if err != nil {
		return nil, err
	}
	return receipt, stageV4ParticipantReceipt(tx, key, receipt, budget)
}

func (e v4ParticipantEvidence) participantBudget(ctx context.Context, st RaftControlMetadataReader, index, applied uint64, key, receipt []byte) (v4ControlBudget, error) {
	enabled, err := dedicatedV4ControlEnabled(ctx, st)
	if err != nil {
		return v4ControlBudget{}, err
	}
	if enabled {
		// V11 reserves a whole section, independent of replica-local control
		// usage. Never reset a ledger still owned by another participant.
		_, err := st.ReadRaftControlMetadata(ctx, []byte(v4ControlBudgetKey))
		if !errors.Is(err, ErrKeyNotFound) {
			return v4ControlBudget{}, errors.Join(ErrInvalidExportBudget, err)
		}
		b := newV4ControlBudget()
		b.add(len(key), len(receipt))
		b.add(len(v4ControlBudgetKey), v4ControlBudgetBytes)
		b.certified = true
		return b, b.err()
	}
	// A durable store marker can lag entries that made no local write.
	// Only consume capacity certified for the immediate predecessor.
	if applied != index-1 {
		return v4ControlBudget{}, ErrInvalidExportBudget
	}
	return e.receiptBudget(applied, key, receipt)
}

func (p v4ParticipantPrepare) receiptFor(index uint64, request v4ParticipantPrepare) ([]byte, error) {
	receipt, err := json.Marshal(v4ParticipantReceipt{index, p})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(receipt) > migrationCaptureMaxEncodedBytes {
		return nil, ErrValueTooLarge
	}
	proposed, err := json.Marshal(v4ParticipantReceipt{index, request})
	if err != nil || !bytes.Equal(proposed, receipt) {
		return nil, errors.Join(errV4ParticipantEvidence, err)
	}
	return receipt, nil
}

func stageV4ParticipantReceipt(ctx context.Context, key, receipt []byte, budget v4ControlBudget) error {
	if sc, _ := ctx.Value(memoryEntryKey{}).(*memoryRaftEntry); sc.activeV4Scope() {
		if err := budget.stage(ctx, sc.owner); err != nil {
			return err
		}
		sc.writeControlMetadata(key, receipt, false)
		return nil
	}
	if sc, _ := ctx.Value(raftEntryScopeKey{}).(*raftEntryScope); sc.activeV4Scope() {
		if err := budget.stage(ctx, sc.store); err != nil {
			return err
		}
		physical, err := raftControlKey(key)
		if err != nil {
			return err
		}
		sc.participantReceipt = true
		return sc.writeControlMetadata(physical, receipt, false)
	}
	return ErrRaftControlScopeRequired
}

func retryV4ParticipantPrepare(ctx context.Context, st v4ParticipantStore, index, applied uint64, raw []byte, request v4ParticipantPrepare) (bool, error) {
	var prior v4ParticipantReceipt
	if err := decodeOnlineTransfer(raw, &prior); err != nil {
		return false, err
	}
	if prior.Index > applied || index < prior.Index || !prior.matchesParticipant(st.v4ParticipantIdentity(), request.JobID) {
		return false, errV4ParticipantEvidence
	}
	if err := checkV4RetainedHold(ctx, st, prior.Prepare.Hold, applied); err != nil {
		return false, err
	}
	candidate, err := json.Marshal(v4ParticipantReceipt{prior.Index, request})
	if err != nil {
		return false, errors.WithStack(err)
	}
	conflict := !request.validAt(prior.Index-1) || !bytes.Equal(candidate, raw)
	if index > applied {
		if sc, _ := ctx.Value(raftEntryScopeKey{}).(*raftEntryScope); sc != nil {
			sc.forceSync = true
		}
		_, err = StageRaftEntryProgress(ctx, index)
	}
	return conflict, err
}

func (r v4ParticipantReceipt) matchesParticipant(local raftbootstrap.Identity, job uint64) bool {
	return r.Index != 0 && r.Prepare.JobID == job && r.Prepare.validAt(r.Index-1) && r.Prepare.participantIdentity() == local
}

func v4ParticipantApplied(ctx context.Context) (uint64, error) {
	if sc, _ := ctx.Value(memoryEntryKey{}).(*memoryRaftEntry); sc.activeV4Scope() {
		return sc.owner.controlAppliedIndex, nil
	}
	if sc, _ := ctx.Value(raftEntryScopeKey{}).(*raftEntryScope); sc.activeV4Scope() {
		index, _, err := sc.store.LastAppliedIndex()
		return index, err
	}
	return 0, ErrRaftControlScopeRequired
}
