package kv

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"math"
	"slices"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

type v4ExportPlanner interface {
	PlanV4ExportPage(context.Context, v4.Codec, store.MigrationV4BracketProjection,
		store.MVCCHistoryHold, store.MigrationV4PageLimits, uint64, *v4.Cursor) (store.V4ExportPage, error)
}

// CheckV4SourceExportData bounds the entire fenced export before the first
// PREPARE proposal. Every bracket must reach its terminal page within both
// its page allowance and the target's private-generation allowance.
func CheckV4SourceExportData(ctx context.Context, st store.MVCCStore, codec v4.Codec,
	command V4SourcePrepareCommand, source V4SourcePreparation,
) error {
	planner, ok := st.(v4ExportPlanner)
	if !ok || codec == nil {
		return errors.WithStack(store.ErrNotSupported)
	}
	if source.CutEntry.Index == 0 {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	cut, plan := command.Cut, command.Plan
	if err := validateV4SourceExportPlan(cut, command.Witness.Cluster, source, plan); err != nil {
		return err
	}
	manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
	if err != nil {
		return errors.WithStack(err)
	}
	var bracket int
	for _, entry := range manifest.Entries() {
		if entry.Disposition == distribution.MigrationV4Export {
			if _, err := measureV4SourceExportBracket(ctx, planner, codec, entry, source.Hold, command, plan.TargetBrackets[bracket]); err != nil {
				return err
			}
			bracket++
		}
	}
	return nil
}

// PlanV4SourceExport measures a fenced source within the supplied per-bracket
// ceilings. The resulting allowances describe the entire manifest, including
// the terminal page of empty brackets. The caller must resolve the target hold
// from its own applied Raft state before planning.
func PlanV4SourceExport(ctx context.Context, st store.MVCCStore, codec v4.Codec,
	command V4SourcePrepareCommand, source V4SourcePreparation, target store.MVCCHistoryHold, ceiling V4TargetBracket,
) (V4SourceExportPlan, error) {
	var plan V4SourceExportPlan
	planner, ok := st.(interface {
		v4ExportPlanner
		store.RaftControlMetadataStore
	})
	if !ok || codec == nil {
		return plan, errors.WithStack(store.ErrNotSupported)
	}
	cut := command.Cut
	if err := checkV4SourceExportBindingForPlan(command, source, target); err != nil {
		return plan, err
	}
	manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
	if err != nil || manifest.Digest() != source.Manifest {
		return plan, errors.Join(store.ErrMigrationOwnership, err)
	}
	if source.PrepareEntry.Index != 0 {
		return recoverV4SourceExportPlan(ctx, planner, command, source, target, manifest)
	}
	for _, entry := range manifest.Entries() {
		if entry.Disposition != distribution.MigrationV4Export {
			continue
		}
		bracket, credit, err := planV4SourceBracket(ctx, planner, codec, command, source, target, entry, ceiling)
		if err != nil {
			return V4SourceExportPlan{}, err
		}
		plan.SourceCredits = append(plan.SourceCredits, credit)
		plan.TargetBrackets = append(plan.TargetBrackets, bracket)
	}
	plan.CheckpointRecords = true
	slices.SortFunc(plan.SourceCredits, func(a, b store.V4BracketCapacity) int { return cmp.Compare(a.Bracket, b.Bracket) })
	plan.Terminal, err = v4PlannedTerminalCapacity(cut, source, target)
	return plan, err
}

func planV4SourceBracket(ctx context.Context, planner v4ExportPlanner, codec v4.Codec, command V4SourcePrepareCommand,
	source V4SourcePreparation, target store.MVCCHistoryHold, entry distribution.MigrationV4ManifestEntry, bracket V4TargetBracket,
) (V4TargetBracket, store.V4BracketCapacity, error) {
	var credit store.V4BracketCapacity
	var err error
	bracket.Header, err = makeV4SourceOpening(command, source, target, entry)
	if err != nil {
		return bracket, credit, err
	}
	capacity, err := store.V4SourceCheckpointFloor(len(bracket.Header), bracket.Profile, bracket.MaxPages, true)
	if err != nil {
		return bracket, credit, errors.WithStack(err)
	}
	// Physical scan progress can differ after a leadership change. Keep
	// the page ceiling while reserving only the measured logical rows.
	bracket.Generation, err = measureV4SourceExportBracket(ctx, planner, codec, entry, source.Hold, command, bracket)
	return bracket, store.V4BracketCapacity{Bracket: entry.BracketID, MaxPages: bracket.MaxPages, Control: capacity}, err
}

func recoverV4SourceExportPlan(ctx context.Context, meta store.RaftControlMetadataStore, command V4SourcePrepareCommand,
	source V4SourcePreparation, target store.MVCCHistoryHold, manifest distribution.MigrationV4Manifest,
) (V4SourceExportPlan, error) {
	plan := V4SourceExportPlan{CheckpointRecords: true}
	for _, entry := range manifest.Entries() {
		if entry.Disposition != distribution.MigrationV4Export {
			continue
		}
		header, err := makeV4SourceOpening(command, source, target, entry)
		if err != nil {
			return V4SourceExportPlan{}, err
		}
		bracket, err := readV4PlannedBracket(ctx, meta, command.Cut.JobID, entry.BracketID, header)
		if err != nil {
			return V4SourceExportPlan{}, err
		}
		plan.TargetBrackets = append(plan.TargetBrackets, bracket)
	}
	digest, err := v4ExportPlanDigest(plan.TargetBrackets)
	if err != nil || digest != source.ExportPlan {
		return V4SourceExportPlan{}, errors.Join(store.ErrMigrationOwnership, err)
	}
	plan.SourceCredits, plan.Terminal, err = store.ReadV4JobAllowances(ctx, meta, command.Cut.JobID, digest)
	return plan, errors.WithStack(err)
}

func readV4PlannedBracket(ctx context.Context, st store.RaftControlMetadataStore, job, bracket uint64, header []byte) (V4TargetBracket, error) {
	var plan V4TargetBracket
	raw, err := store.ReadV4SourceExportRecord(ctx, st, job, bracket, 0)
	if err != nil {
		return plan, errors.WithStack(err)
	}
	if err := json.Unmarshal(raw, &plan); err != nil || !bytes.Equal(plan.Header, header) {
		return V4TargetBracket{}, errors.Join(store.ErrMigrationOwnership, err)
	}
	return plan, nil
}

func checkV4SourceExportBindingForPlan(command V4SourcePrepareCommand, source V4SourcePreparation, target store.MVCCHistoryHold) error {
	cut := command.Cut
	reservation, err := cut.ReservationDigest()
	targetIdentity := raftbootstrap.Identity{Cluster: command.Witness.Cluster, Group: cut.TargetGroup}
	if err != nil || !validV4SourcePreparation(source, cut.JobID) || source.CutEntry.Index == 0 ||
		command.TargetWatermark != source.TargetWatermark || reservation != source.Reservation ||
		!validMigrationHistoryPayloadHold(target, true) || target.Source.Index <= target.ConfigurationIndex ||
		!v4SourcePrepareHoldMatches(target, cut, targetIdentity, target.Source.Index, target.ConfigurationIndex, reservation) {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	return nil
}

func makeV4SourceOpening(command V4SourcePrepareCommand, source V4SourcePreparation, target store.MVCCHistoryHold,
	entry distribution.MigrationV4ManifestEntry,
) ([]byte, error) {
	cut, cluster := command.Cut, command.Witness.Cluster
	cut.FenceTS, cut.TargetWatermark = source.FenceTS, source.TargetWatermark
	descriptor, err := distribution.OwnershipPartitionDescriptorHash((distribution.MigrationDecision{Cut: cut}).Target())
	if err != nil {
		return nil, errors.WithStack(err)
	}
	sourceDigest, err := V4HistoryHoldDigest(source.Hold)
	if err != nil {
		return nil, err
	}
	targetDigest, err := V4HistoryHoldDigest(target)
	if err != nil {
		return nil, err
	}
	header := &pb.MigrationV4JobHeader{
		JobId: cut.JobID, SourceGroupId: cut.Source.GroupID, TargetGroupId: cut.TargetGroup, BracketId: entry.BracketID,
		SourceLineage: cluster[:], TargetLineage: cluster[:], OwnershipGeneration: V4OwnershipGeneration(source.Reservation),
		SourceConfigurationIndex: source.Hold.ConfigurationIndex, TargetConfigurationIndex: target.ConfigurationIndex,
		DescriptorDigest: descriptor, SourceHoldId: sourceDigest[:], TargetHoldId: targetDigest[:],
		HistoryFloor: source.Hold.Floor, FencedCut: source.FenceTS, RouteStart: cut.Source.Start, RouteEnd: cut.Source.End,
		PhysicalStart: entry.Start, PhysicalEnd: entry.End,
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&pb.MigrationV4AuthenticatedHeader{
		Header: header, AuthorityProof: source.CutEntry.Digest[:],
	})
	return raw, errors.WithStack(err)
}

func v4PlannedTerminalCapacity(cut distribution.MigrationCut, source V4SourcePreparation, target store.MVCCHistoryHold) (store.V4ControlCapacity, error) {
	var digest [32]byte
	for i := range digest {
		digest[i] = 255
	}
	entry := raftengine.AppliedEntryIdentity{Index: math.MaxUint64, Term: math.MaxUint64, Digest: digest}
	source.PrepareEntry, source.ExportPlan = entry, digest
	sourceRaw, err := json.Marshal(source)
	if err != nil {
		return store.V4ControlCapacity{}, errors.WithStack(err)
	}
	targetRaw, err := json.Marshal(V4TargetPreparation{
		Request: digest, Reservation: digest, CapacityPlan: digest, Activation: digest, Hold: target,
		SourceCut: source.CutEntry, SourcePrepared: entry, Applied: entry, Watermark: source.TargetWatermark,
		RedisFenceFloor: source.RedisFenceFloor,
	})
	if err != nil {
		return store.V4ControlCapacity{}, errors.WithStack(err)
	}
	commit, abort, err := distribution.V4TerminalDecisionBytes(cut)
	if err != nil {
		return store.V4ControlCapacity{}, errors.WithStack(err)
	}
	return store.V4TargetTerminalCapacity(cut.JobID, max(len(sourceRaw), len(targetRaw)), commit, abort), nil
}

func measureV4SourceExportBracket(ctx context.Context, planner v4ExportPlanner, codec v4.Codec,
	entry distribution.MigrationV4ManifestEntry, hold store.MVCCHistoryHold, command V4SourcePrepareCommand, bracket V4TargetBracket,
) (store.GenerationCapacity, error) {
	var header v4.AuthenticatedHeader
	if err := codec.DecodeAuthenticatedHeader(bracket.Header, &header); err != nil {
		return store.GenerationCapacity{}, errors.WithStack(err)
	}
	projection := v4BracketProjection(header.Header, entry)
	limit := bracket.MaxPages
	left := bracket.Generation
	command.Plan = nil
	// Reserve framing for a checkpoint proposed by a leader in any later term.
	command.Term = math.MaxUint64
	var prior *v4.Cursor
	for sequence := uint64(1); sequence != 0 && sequence <= limit; sequence++ {
		page, err := planner.PlanV4ExportPage(ctx, codec, projection, hold, bracket.Profile, sequence, prior)
		if err != nil {
			return store.GenerationCapacity{}, errors.Wrapf(err, "plan V4 bracket %d page %d", entry.BracketID, sequence)
		}
		if page.Generation.Rows > left.Rows || page.Generation.Bytes > left.Bytes {
			return store.GenerationCapacity{}, errors.Wrapf(store.ErrInvalidExportBudget, "target generation allowance for V4 bracket %d", entry.BracketID)
		}
		command.Export = &V4SourceExportCheckpoint{Bracket: entry.BracketID, Sequence: sequence, Canonical: page.Canonical, Evidence: page.Evidence}
		if _, err := MarshalV4SourcePrepare(command); err != nil {
			return store.GenerationCapacity{}, errors.Join(store.ErrInvalidExportBudget, err)
		}
		left.Rows -= page.Generation.Rows
		left.Bytes -= page.Generation.Bytes
		if page.Page.Terminal {
			return store.GenerationCapacity{
				Rows: bracket.Generation.Rows - left.Rows, Bytes: bracket.Generation.Bytes - left.Bytes,
			}, nil
		}
		prior = page.Page.NextCursor
	}
	return store.GenerationCapacity{}, errors.Wrapf(store.ErrInvalidExportBudget, "page allowance for V4 bracket %d", entry.BracketID)
}

func v4BracketProjection(h *v4.JobHeader, entry distribution.MigrationV4ManifestEntry) store.MigrationV4BracketProjection {
	p := store.MigrationV4BracketProjection{Header: h}
	if entry.Family != distribution.MigrationFamilyLegacyListMetaDelta {
		p.SelectKey = func(key []byte) (bool, error) {
			return entry.ContainsRoutedKey(key, h.RouteStart, h.RouteEnd, routeFilterKey), nil
		}
	}
	return p
}
