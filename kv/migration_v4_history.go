package kv

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type v4HistoryConfirmer interface {
	BootstrapMetadataReader
	ConfirmV4HistoryHold(context.Context, uint64, store.MVCCHistoryHold, store.MVCCActivation, raftbootstrap.Digest) (store.MVCCHistoryWatermarks, error)
}

func (f *kvFSM) confirmV4HistoryHold(ctx context.Context, hold store.MVCCHistoryHold, activation store.MVCCActivation) (store.MVCCHistoryWatermarks, error) {
	var zero store.MVCCHistoryWatermarks
	if !f.matchesV4Confirmation(hold, activation) {
		return zero, errors.WithStack(store.ErrStaleMVCCHistoryHold)
	}
	st, ok := f.store.(v4HistoryConfirmer)
	if !ok {
		return zero, errors.WithStack(store.ErrNotSupported)
	}
	id := f.raftBootstrapIdentity
	policy, err := readAppliedBootstrapPolicy(ctx, st, id, f.pendingApplyIdx-1)
	if errors.Is(err, store.ErrKeyNotFound) {
		return zero, errors.WithStack(store.ErrStaleMVCCHistoryHold)
	}
	if err != nil {
		return zero, err
	}
	if policy.Version != raftbootstrap.PolicyRouteVersion || policy.Reservation != nil {
		return zero, errors.WithStack(store.ErrStaleMVCCHistoryHold)
	}
	// The native image supplies membership, roles and addresses. The protected
	// policy supplies the key pins and must agree on the complete configuration.
	var expected PreparedBootstrapActivation
	expected.Probe.Identity = id
	expected.Probe.Configuration = policy.Configuration
	proof, err := BootstrapActivationProofFromNative(id, *f.pendingNativeConfiguration, expected)
	if err != nil {
		return zero, errors.Join(store.ErrStaleMVCCHistoryHold, err)
	}
	roster, err := raftbootstrap.ConfigurationDigest(proof.Configuration)
	if err != nil {
		return zero, errors.WithStack(err)
	}
	marks, err := st.ConfirmV4HistoryHold(ctx, f.pendingApplyIdx, hold, activation, roster)
	return marks, errors.WithStack(err)
}

func (f *kvFSM) matchesV4Confirmation(h store.MVCCHistoryHold, a store.MVCCActivation) bool {
	actual := f.pendingNativeConfiguration
	id := f.raftBootstrapIdentity
	return actual != nil && stableMigrationConfiguration(*actual) && f.pendingApplyIdx > h.PrepareIndex &&
		id.Group == h.Source.SourceGroupID && a.Group == id.Group && a.Lineage == id.Cluster
}
