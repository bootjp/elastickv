package kv

import (
	"bytes"
	"context"
	"slices"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type MVCCHistoryReclamationCommand struct {
	Reclamation     store.MVCCHistoryReclamation
	Configuration   uint64
	DrainedReplicas []uint64
	Acknowledgments []store.MVCCHistoryReclamationEvidence
}

func (c mvccHistoryCommand) hasOneOperation() bool {
	switch {
	case c.Hold != nil:
		return c.Cleanup == nil && c.Reclaim == nil
	case c.Cleanup != nil:
		return c.Reclaim == nil
	default:
		return c.Reclaim != nil
	}
}

func MarshalMVCCHistoryReclamation(cmd MVCCHistoryReclamationCommand) ([]byte, error) {
	return marshalMVCCHistory(mvccHistoryCommand{Reclaim: &cmd})
}

func (f *kvFSM) applyMVCCHistoryReclamation(ctx context.Context, cmd MVCCHistoryReclamationCommand) any {
	configuration := cmd.Reclamation.Hold
	configuration.ConfigurationIndex = cmd.Configuration
	if !f.matchesMVCCHistoryConfiguration(configuration) {
		return errors.WithStack(ErrMigrationConfigurationChanged)
	}
	conf := f.pendingNativeConfiguration
	replicas := append(slices.Clone(conf.Voters), conf.Learners...)
	slices.Sort(replicas)
	reclaimer, ok := f.store.(store.MVCCHistoryReclaimer)
	if !ok {
		return haltErr(errors.WithStack(store.ErrNotSupported))
	}
	reclaim := cmd.Reclamation
	start, end := readinessRouteRange(reclaim.Key, nextScanCursor(reclaim.Key))
	if bytes.Compare(start, reclaim.Hold.Start) < 0 ||
		(reclaim.Hold.End != nil && (end == nil || bytes.Compare(end, reclaim.Hold.End) > 0)) {
		return errors.WithStack(store.ErrMVCCHistoryRangeFence)
	}
	var err error
	if reclaim.DeleteIndex == 0 {
		if cmd.Configuration != reclaim.Hold.ConfigurationIndex || len(cmd.Acknowledgments) != 0 ||
			!slices.Equal(cmd.DrainedReplicas, replicas) {
			return errors.WithStack(ErrInvalidRequest)
		}
		reclaim.DeleteIndex = f.pendingApplyIdx
		err = reclaimer.BeginMVCCHistoryReclamation(ctx, reclaim)
	} else {
		if len(cmd.DrainedReplicas) != 0 || len(cmd.Acknowledgments) != len(replicas) {
			return errors.WithStack(ErrInvalidRequest)
		}
		for j, replica := range replicas {
			ack := cmd.Acknowledgments[j]
			if ack.Replica != replica || ack.DeleteIndex != reclaim.DeleteIndex || ack.FSMGeneration == [16]byte{} {
				return errors.WithStack(ErrInvalidRequest)
			}
		}
		err = reclaimer.ReleaseMVCCHistoryReclamation(ctx, f.pendingApplyIdx, reclaim)
	}
	if errors.Is(err, store.ErrStaleMVCCHistoryHold) || errors.Is(err, store.ErrMVCCHistoryRangeFence) {
		return err
	}
	if err != nil {
		return haltErr(errors.Wrap(err, "apply MVCC history reclamation"))
	}
	return reclaim
}
