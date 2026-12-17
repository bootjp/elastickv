package kv

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const routeDrainFrame = raftengine.RouteScopedMigrationFrame + "D"

// RouteDrainRequest publishes only the exact inventory covered by the
// approvals. Publication alone does not upgrade the policy or allow imports.
type RouteDrainRequest struct {
	Activation RouteScopedMigrationActivation
	Inventory  store.MigrationDrainInventory
}

func (r RouteDrainRequest) MarshalFrame() ([]byte, error) {
	cmd, d := r.Activation, r.Inventory
	if cmd.Group != d.Group || cmd.Lineage != d.Lineage || cmd.DrainFence != d.FenceDigest || len(cmd.Authorization) == 0 {
		return nil, errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	if _, err := MarshalRouteScopedMigrationActivation(cmd); err != nil {
		return nil, err
	}
	attempt, err := d.ActivationAttempt()
	if err != nil || attempt != cmd.Attempt {
		return nil, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	body, err := json.Marshal(r)
	if err != nil || len(body) > maxMarshaledCommandSize-len(routeDrainFrame) {
		return nil, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	return append([]byte(routeDrainFrame), body...), nil
}

func ValidateRouteFrame(data []byte) error {
	if bytes.HasPrefix(data, []byte(v4TransferFrame)) {
		_, err := decodeV4Transfer(data)
		return err
	}
	_, _, err := decodeRouteCommand(data)
	return err
}

// NextRouteActivationFrame is only a scheduling hint. Native admission
// independently repeats all checks under the leader's current configuration.
func NextRouteActivationFrame(ctx context.Context, db store.MVCCStore, r RouteDrainRequest) ([]byte, bool, error) {
	if r.Activation.Manifest != RouteScopedMigrationManifest() {
		return nil, false, errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	st, ok := db.(routeActivationStore)
	if !ok {
		return nil, false, errors.WithStack(store.ErrNotSupported)
	}
	version, err := readMigrationVersionIdentity(ctx, st)
	if err != nil {
		return nil, false, err
	}
	if version == store.RouteScopedVersion {
		err := verifyActiveRouteLayout(ctx, st)
		return nil, err == nil, err
	}
	if version != migrationIdentityAdoptionVersion {
		return nil, false, errRouteActivationDisabled
	}
	applied, known, err := st.LastAppliedIndex()
	if err != nil || !known {
		return nil, false, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	return r.frameAt(applied)
}

func verifyActiveRouteLayout(ctx context.Context, st store.RaftControlMetadataReader) error {
	raw, err := st.ReadRaftControlMetadata(ctx, migrationVersionIdentityKey)
	if err != nil {
		return errors.WithStack(err)
	}
	record, err := store.DecodeRouteActivationRecord(raw)
	if err != nil || !record.DedicatedControl {
		return errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	return nil
}

func (r RouteDrainRequest) frameAt(applied uint64) ([]byte, bool, error) {
	drain, err := r.MarshalFrame()
	if err != nil {
		return nil, false, err
	}
	switch r.Inventory.Index {
	case applied + 1:
		return drain, false, nil
	case applied:
		body, err := MarshalRouteScopedMigrationActivation(r.Activation)
		return body, false, err
	default:
		return nil, false, errors.Wrap(ErrMVCCActivationUnauthorized, "signed inventory does not match current applied index")
	}
}

func decodeRouteCommand(data []byte) (RouteScopedMigrationActivation, *store.MigrationDrainInventory, error) {
	if !bytes.HasPrefix(data, []byte(routeDrainFrame)) {
		cmd, err := DecodeRouteScopedMigrationActivation(data)
		return cmd, nil, err
	}
	var r RouteDrainRequest
	if len(data) > maxMarshaledCommandSize || json.Unmarshal(data[len(routeDrainFrame):], &r) != nil {
		return RouteScopedMigrationActivation{}, nil, errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	canonical, err := r.MarshalFrame()
	if err != nil || !bytes.Equal(canonical, data) {
		return RouteScopedMigrationActivation{}, nil, errors.Join(ErrMVCCActivationUnauthorized, err)
	}
	return r.Activation, &r.Inventory, nil
}

func (f *kvFSM) stageDrainRequest(ctx context.Context, st routeActivationStore, logical store.MVCCActivation, cmd RouteScopedMigrationActivation, d store.MigrationDrainInventory) error {
	if d.Index != f.pendingApplyIdx {
		return errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	if err := f.requireRoutePredecessor(ctx, st, d.Index); err != nil {
		return err
	}
	if err := f.routeActivationAuthorizer(cmd, *f.pendingNativeConfiguration, cmd.Attempt, logical); err != nil {
		return err
	}
	return errors.Wrap(st.StageMigrationDrainInventory(ctx, d), "publish signed route drain inventory")
}
