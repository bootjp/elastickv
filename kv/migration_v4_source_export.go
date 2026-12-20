package kv

import (
	"context"
	"math"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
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
			if err := checkV4SourceExportBracket(ctx, planner, codec, entry, source.Hold, command, plan.TargetBrackets[bracket]); err != nil {
				return err
			}
			bracket++
		}
	}
	return nil
}

func checkV4SourceExportBracket(ctx context.Context, planner v4ExportPlanner, codec v4.Codec,
	entry distribution.MigrationV4ManifestEntry, hold store.MVCCHistoryHold, command V4SourcePrepareCommand, bracket V4TargetBracket,
) error {
	var header v4.AuthenticatedHeader
	if err := codec.DecodeAuthenticatedHeader(bracket.Header, &header); err != nil {
		return errors.WithStack(err)
	}
	projection := v4BracketProjection(header.Header, entry)
	left := bracket.Generation
	command.Plan = nil
	// Reserve framing for a checkpoint proposed by a leader in any later term.
	command.Term = math.MaxUint64
	var prior *v4.Cursor
	for sequence := uint64(1); sequence <= bracket.MaxPages; sequence++ {
		page, err := planner.PlanV4ExportPage(ctx, codec, projection, hold, bracket.Profile, sequence, prior)
		if err != nil {
			return errors.Wrapf(err, "plan V4 bracket %d page %d", entry.BracketID, sequence)
		}
		if page.Generation.Rows > left.Rows || page.Generation.Bytes > left.Bytes {
			return errors.Wrapf(store.ErrInvalidExportBudget, "target generation allowance for V4 bracket %d", entry.BracketID)
		}
		command.Export = &V4SourceExportCheckpoint{Bracket: entry.BracketID, Sequence: sequence, Canonical: page.Canonical, Evidence: page.Evidence}
		if _, err := MarshalV4SourcePrepare(command); err != nil {
			return errors.Join(store.ErrInvalidExportBudget, err)
		}
		if page.Page.Terminal {
			return nil
		}
		left.Rows -= page.Generation.Rows
		left.Bytes -= page.Generation.Bytes
		prior = page.Page.NextCursor
	}
	return errors.Wrapf(store.ErrInvalidExportBudget, "page allowance for V4 bracket %d", entry.BracketID)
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
