package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

const v4TargetPrepareFrame = "\xf4V4T"

var ErrV4TargetWatermarkExceeded = errors.New("V4 target applied watermark exceeds the source fence")

// V4TargetPrepareCommand carries the exact independently applied source cut
// and export plan. Only a protected controller may submit a plan it resolved
// under the catalog and source applied-read barriers.
type V4TargetPrepareCommand struct {
	Cut                    distribution.MigrationCut
	Source                 V4SourcePreparation
	Witness                raftbootstrap.Witness
	Term                   uint64
	Brackets               []V4TargetBracket
	Terminal               store.V4ControlCapacity
	CapacityRecords        bool `json:",omitempty"`
	InheritRedisFenceFloor bool `json:",omitempty"`
}

type V4TargetBracket struct {
	Header     []byte
	Profile    store.MigrationV4PageLimits
	Generation store.GenerationCapacity
	MaxPages   uint64
}

type V4TargetPreparation struct {
	Request, Reservation, CapacityPlan, Activation [32]byte
	Hold                                           store.MVCCHistoryHold
	SourceCut, SourcePrepared, Applied             raftengine.AppliedEntryIdentity
	Watermark                                      uint64
	RedisFenceFloor                                uint64 `json:",omitempty"`
}

func MarshalV4TargetPrepare(c V4TargetPrepareCommand) ([]byte, error) {
	const maxBrackets = 64
	if !c.valid() || len(c.Brackets) == 0 || len(c.Brackets) > maxBrackets {
		return nil, errors.WithStack(ErrInvalidRequest)
	}
	raw, err := json.Marshal(c)
	if err != nil || len(raw) > maxMarshaledCommandSize-len(v4TargetPrepareFrame) {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	return append([]byte(v4TargetPrepareFrame), raw...), nil
}

func (c V4TargetPrepareCommand) valid() bool {
	if c.Term == 0 || c.Witness.Group != c.Cut.TargetGroup || !v4UndecidedReservation(c.Cut) ||
		!validV4SourcePreparation(c.Source, c.Cut.JobID) || c.Source.PrepareEntry.Index == 0 ||
		!c.validRedisFenceFloor() {
		return false
	}
	return c.matchesSourcePlan()
}

func (c V4TargetPrepareCommand) validRedisFenceFloor() bool {
	return !c.InheritRedisFenceFloor || (c.Source.RedisFenceFloor != 0 && c.Source.RedisFenceFloor <= c.Source.FenceTS)
}

func (c V4TargetPrepareCommand) matchesSourcePlan() bool {
	digest, err := c.Cut.ReservationDigest()
	if err != nil || digest != c.Source.Reservation {
		return false
	}
	plan, err := v4ExportPlanDigest(c.Brackets)
	return err == nil && plan == c.Source.ExportPlan
}

func decodeV4TargetPrepare(raw []byte) (V4TargetPrepareCommand, error) {
	var c V4TargetPrepareCommand
	if len(raw) > maxMarshaledCommandSize || !bytes.HasPrefix(raw, []byte(v4TargetPrepareFrame)) {
		return c, errors.WithStack(ErrInvalidRequest)
	}
	if err := json.Unmarshal(raw[len(v4TargetPrepareFrame):], &c); err != nil {
		return c, errors.Join(ErrInvalidRequest, err)
	}
	canonical, err := MarshalV4TargetPrepare(c)
	if err != nil || !bytes.Equal(canonical, raw) {
		return c, errors.Join(ErrInvalidRequest, err)
	}
	return c, nil
}

func (f *kvFSM) applyV4TargetPrepare(ctx context.Context, raw []byte) any {
	st, ok := f.store.(v4SourcePrepareStore)
	entry, indexed := f.v4ParticipantApplyIdentity(raw)
	if !ok || !indexed || f.migrationCodec == nil {
		return haltErr(errors.WithStack(ErrInvalidRequest))
	}
	c, err := decodeV4TargetPrepare(raw)
	if err != nil {
		return haltErr(err)
	}
	if c.Term != entry.Term {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	var receipt V4TargetPreparation
	err = st.ApplyRaftEntry(ctx, entry.Index, func(tx context.Context) error {
		var err error
		receipt, err = f.stageV4TargetPrepare(tx, st, c, entry)
		return err
	})
	switch {
	case err == nil:
		if f.hlc != nil {
			f.hlc.Observe(c.Source.FenceTS)
		}
		return receipt
	case errors.IsAny(err, store.ErrMigrationOwnership, store.ErrInvalidExportBudget):
		return errors.WithStack(err)
	default:
		return haltErr(err)
	}
}

func (f *kvFSM) stageV4TargetPrepare(ctx context.Context, st v4SourcePrepareStore, c V4TargetPrepareCommand,
	entry raftengine.AppliedEntryIdentity,
) (V4TargetPreparation, error) {
	var receipt V4TargetPreparation
	replay, err := store.StageRaftEntryProgress(ctx, entry.Index)
	if err != nil {
		return receipt, errors.WithStack(err)
	}
	requestBody := c
	requestBody.Term = 0
	requestBody.CapacityRecords = false
	body, err := json.Marshal(requestBody)
	if err != nil {
		return receipt, errors.WithStack(err)
	}
	request := sha256.Sum256(body)
	if !replay {
		if err := store.CheckV4ParticipantUndecided(ctx, st, c.Cut.JobID); err != nil {
			return receipt, errors.WithStack(err)
		}
	}
	stored, err := store.ReadV4TargetPreparation(ctx, st, c.Cut.JobID)
	if err == nil {
		receipt, err := decodeV4TargetReceipt(stored, request, entry, replay)
		if err != nil || replay {
			return receipt, err
		}
		return receipt, f.checkV4TargetRetry(ctx, st, c, receipt)
	}
	if !errors.Is(err, store.ErrKeyNotFound) {
		return receipt, errors.WithStack(err)
	}
	if replay {
		return receipt, errors.WithStack(store.ErrMigrationOwnership)
	}
	return f.prepareV4Target(ctx, st, c, request, entry)
}

func decodeV4TargetReceipt(raw []byte, request [32]byte, entry raftengine.AppliedEntryIdentity, replay bool) (V4TargetPreparation, error) {
	var receipt V4TargetPreparation
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return receipt, errors.WithStack(err)
	}
	if receipt.Request != request || !validV4SourceApplyIdentity(receipt.Applied) || (replay && receipt.Applied != entry) {
		return receipt, errors.WithStack(store.ErrMigrationOwnership)
	}
	return receipt, nil
}

func (f *kvFSM) checkV4TargetRetry(ctx context.Context, st v4SourcePrepareStore, c V4TargetPrepareCommand,
	receipt V4TargetPreparation,
) error {
	policy, activation, err := f.readV4ParticipantPolicy(ctx, st, c.Witness)
	if err != nil {
		return err
	}
	hold, err := f.v4TargetHistory(ctx, st, c, policy.Identity, activation)
	if err != nil {
		return err
	}
	if receipt.RedisFenceFloor != c.inheritedRedisFenceFloor() ||
		receipt.Activation != policy.RouteActivation || !hold.SameHistoryJob(receipt.Hold) ||
		hold.Floor != receipt.Hold.Floor || hold.PrepareIndex != receipt.Hold.PrepareIndex {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	return f.checkV4TargetRetryCapacity(ctx, st, c, receipt, hold)
}

func (f *kvFSM) checkV4TargetRetryCapacity(ctx context.Context, st v4SourcePrepareStore, c V4TargetPrepareCommand, receipt V4TargetPreparation, hold store.MVCCHistoryHold) error {
	guard, err := st.MigrationReadinessForJob(ctx, c.Cut.JobID)
	if err != nil {
		return errors.WithStack(err)
	}
	if !c.matchesTargetGuard(guard, hold) {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	cut, plans, err := c.targetCapacityPlan(f.migrationCodec, hold)
	if err != nil {
		return err
	}
	return checkV4TargetCapacity(ctx, st, cut, plans, c.Terminal, receipt.CapacityPlan)
}

func (c V4TargetPrepareCommand) matchesTargetGuard(guard store.TargetStagedReadinessState, hold store.MVCCHistoryHold) bool {
	return guard.Armed && !guard.SourceWriteFence && !guard.SourceReadFence && guard.MigrationJobID == c.Cut.JobID &&
		guard.MinWriteTSExclusive == c.Source.FenceTS && guard.RetentionPinTS == hold.Floor &&
		guard.ExpectedCutoverVersion == c.Cut.Version+1 && v4SourceGuardRangeMatches(guard, hold)
}

func (c V4TargetPrepareCommand) inheritedRedisFenceFloor() uint64 {
	if c.InheritRedisFenceFloor {
		return c.Source.RedisFenceFloor
	}
	return 0
}

func (f *kvFSM) prepareV4Target(ctx context.Context, st v4SourcePrepareStore, c V4TargetPrepareCommand,
	request [32]byte, entry raftengine.AppliedEntryIdentity,
) (V4TargetPreparation, error) {
	policy, activation, err := f.readV4ParticipantPolicy(ctx, st, c.Witness)
	if err != nil {
		return V4TargetPreparation{}, err
	}
	hold, err := f.v4TargetHistory(ctx, st, c, policy.Identity, activation)
	if err != nil {
		return V4TargetPreparation{}, err
	}
	receipt := V4TargetPreparation{Request: request, Reservation: c.Source.Reservation, Activation: policy.RouteActivation,
		Hold: hold, SourceCut: c.Source.CutEntry, SourcePrepared: c.Source.PrepareEntry, Applied: entry,
		Watermark: max(1, f.store.LastCommitTS()), RedisFenceFloor: c.inheritedRedisFenceFloor()}
	if receipt.Watermark > c.Source.FenceTS {
		return receipt, errors.Join(store.ErrMigrationOwnership, ErrV4TargetWatermarkExceeded)
	}
	if receipt.Watermark < c.Source.TargetWatermark {
		return receipt, errors.WithStack(store.ErrMigrationOwnership)
	}
	return f.stageV4TargetGuardAndCapacity(ctx, st, c, receipt)
}

func (f *kvFSM) v4TargetHistory(ctx context.Context, st v4SourcePrepareStore, c V4TargetPrepareCommand,
	id raftbootstrap.Identity, activation uint64,
) (store.MVCCHistoryHold, error) {
	hold, _, found, err := st.ReadMVCCHistoryHold(ctx)
	if err != nil {
		return hold, errors.WithStack(err)
	}
	sourceID := raftbootstrap.Identity{Cluster: id.Cluster, Group: c.Cut.Source.GroupID}
	if !found || !v4SourcePrepareHoldMatches(hold, c.Cut, id, activation, c.Witness.ConfigurationIndex, c.Source.Reservation) ||
		!v4SourcePrepareHoldMatches(c.Source.Hold, c.Cut, sourceID, c.Source.Hold.Source.Index, c.Source.Hold.ConfigurationIndex, c.Source.Reservation) {
		return hold, errors.WithStack(store.ErrMigrationOwnership)
	}
	return hold, nil
}

func (f *kvFSM) stageV4TargetGuardAndCapacity(ctx context.Context, st v4SourcePrepareStore,
	c V4TargetPrepareCommand, receipt V4TargetPreparation,
) (V4TargetPreparation, error) {
	if _, err := st.MigrationReadinessForJob(ctx, c.Cut.JobID); err == nil {
		return receipt, errors.WithStack(store.ErrMigrationOwnership)
	} else if !errors.Is(err, store.ErrKeyNotFound) {
		return receipt, errors.WithStack(err)
	}
	if err := c.checkV4TerminalCapacity(receipt); err != nil {
		return receipt, err
	}
	state := store.TargetStagedReadinessState{JobID: c.Cut.JobID, MigrationJobID: c.Cut.JobID,
		RouteStart: c.Cut.Source.Start, RouteEnd: c.Cut.Source.End, ExpectedCutoverVersion: c.Cut.Version + 1,
		MinWriteTSExclusive: c.Source.FenceTS, RetentionPinTS: receipt.Hold.Floor, Armed: true}
	if err := st.CheckV4MigrationReadinessBudget(ctx, &state); err != nil {
		return receipt, errors.WithStack(err)
	}
	cut, plans, err := c.targetCapacityPlan(f.migrationCodec, receipt.Hold)
	if err != nil {
		return receipt, err
	}
	receipt.CapacityPlan, err = stageV4TargetCapacity(ctx, st, cut, plans, c.Terminal, c.CapacityRecords)
	if err != nil {
		return receipt, err
	}
	if err := st.ApplyTargetStagedReadinessAt(ctx, state, receipt.Applied.Index); err != nil {
		return receipt, errors.WithStack(err)
	}
	return receipt, stageV4TargetReceipt(ctx, st, cut.JobID, receipt)
}

func stageV4TargetReceipt(ctx context.Context, st store.RaftControlMetadataStore, job uint64, receipt V4TargetPreparation) error {
	raw, err := json.Marshal(receipt)
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(store.StageV4TargetPreparation(ctx, st, job, raw))
}

func (c V4TargetPrepareCommand) targetCapacityPlan(codec v4.Codec, hold store.MVCCHistoryHold) (distribution.MigrationCut, []V4BracketPlan, error) {
	cut := c.Cut
	cut.FenceTS, cut.TargetWatermark = c.Source.FenceTS, c.Source.TargetWatermark
	plans, err := c.targetBracketPlans(codec, hold)
	return cut, plans, err
}

func (c V4TargetPrepareCommand) targetBracketPlans(codec v4.Codec, hold store.MVCCHistoryHold) ([]V4BracketPlan, error) {
	manifest, err := distribution.PlanMigrationV4Manifest(c.Cut.Source.Start, c.Cut.Source.End)
	if err != nil || manifest.Digest() != c.Source.Manifest {
		return nil, errors.Join(store.ErrMigrationOwnership, err)
	}
	var plans []V4BracketPlan
	for _, entry := range manifest.Entries() {
		if entry.Disposition != distribution.MigrationV4Export {
			continue
		}
		if len(plans) == len(c.Brackets) {
			return nil, errors.WithStack(store.ErrMigrationOwnership)
		}
		plan, err := c.targetBracketPlan(codec, c.Brackets[len(plans)], hold, entry)
		if err != nil {
			return nil, err
		}
		plans = append(plans, plan)
	}
	if len(plans) != len(c.Brackets) {
		return nil, errors.WithStack(store.ErrMigrationOwnership)
	}
	return plans, nil
}

func (c V4TargetPrepareCommand) targetBracketPlan(codec v4.Codec, bracket V4TargetBracket, hold store.MVCCHistoryHold,
	entry distribution.MigrationV4ManifestEntry,
) (V4BracketPlan, error) {
	var auth v4.AuthenticatedHeader
	if err := codec.DecodeAuthenticatedHeader(bracket.Header, &auth); err != nil {
		return V4BracketPlan{}, errors.Join(store.ErrMigrationOwnership, err)
	}
	h := auth.Header
	if err := c.checkV4TargetHeader(h, auth.AuthorityProof, hold); err != nil {
		return V4BracketPlan{}, err
	}
	projection := v4BracketProjection(h, entry)
	authority := store.MigrationV4TransferAuthority{
		Codec: codec, Projection: &projection,
		VerifyHeader: func(a *v4.AuthenticatedHeader) error {
			if !codec.EqualJobHeaders(a.Header, h) || !bytes.Equal(a.AuthorityProof, auth.AuthorityProof) {
				return errors.WithStack(store.ErrMigrationOwnership)
			}
			return nil
		},
		PageProfile: func(context.Context, [32]byte) (store.MigrationV4PageLimits, error) {
			return bracket.Profile, nil
		},
	}
	p := PreparedBracket{Group: c.Cut.TargetGroup, Header: bracket.Header, Capacity: bracket.Generation, Authority: authority}
	return V4BracketPlan{PreparedBracket: p, MaxPages: bracket.MaxPages, Profile: bracket.Profile}, nil
}

func V4HistoryHoldDigest(hold store.MVCCHistoryHold) ([32]byte, error) {
	raw, err := json.Marshal(hold)
	if err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	return sha256.Sum256(raw), nil
}

// V4OwnershipGeneration identifies an ownership incarnation, including
// when the same range returns to an earlier owner under a new reservation.
func V4OwnershipGeneration(reservation [32]byte) string {
	return hex.EncodeToString(reservation[:])
}

func (c V4TargetPrepareCommand) checkV4TargetHeader(h *v4.JobHeader, proof []byte, hold store.MVCCHistoryHold) error {
	if h == nil || h.TargetConfigurationIndex != hold.ConfigurationIndex || !bytes.Equal(h.TargetLineage, c.Witness.Cluster[:]) {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	if err := c.Source.checkV4SourceHeader(c.Cut, h, proof, c.Witness.Cluster); err != nil {
		return err
	}
	target, err := V4HistoryHoldDigest(hold)
	if err != nil {
		return err
	}
	if !bytes.Equal(h.TargetHoldID, target[:]) {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	return nil
}

func (c V4TargetPrepareCommand) checkV4TerminalCapacity(receipt V4TargetPreparation) error {
	commit, abort, err := distribution.V4TerminalDecisionBytes(c.Cut)
	if err != nil {
		return errors.WithStack(err)
	}
	for i := range receipt.CapacityPlan {
		receipt.CapacityPlan[i] = 255
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return errors.WithStack(err)
	}
	minimum := store.V4TargetTerminalCapacity(c.Cut.JobID, len(raw), commit, abort)
	if c.Terminal.Records < minimum.Records || c.Terminal.Bytes < minimum.Bytes {
		return errors.WithStack(store.ErrInvalidExportBudget)
	}
	return nil
}
