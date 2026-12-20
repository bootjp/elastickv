package kv

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"slices"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// V4BracketPlan is a bounded export allowance from the applied source cut.
type V4BracketPlan struct {
	PreparedBracket
	MaxPages uint64
	Profile  store.MigrationV4PageLimits
}

// StageV4TargetCapacity opens every private bracket and reserves all of its
// capacity in the caller's indexed batch. The participant command must
// verify authority and publish its receipt in that batch. The caller must
// discard the batch if any bracket fails, including the last one.
func StageV4TargetCapacity(ctx context.Context, st store.RaftControlMetadataStore,
	cut distribution.MigrationCut, plans []V4BracketPlan, terminal store.V4ControlCapacity,
) ([32]byte, error) {
	return stageV4TargetCapacity(ctx, st, cut, plans, terminal, true)
}

func stageV4TargetCapacity(ctx context.Context, st store.RaftControlMetadataStore,
	cut distribution.MigrationCut, plans []V4BracketPlan, terminal store.V4ControlCapacity, current bool,
) ([32]byte, error) {
	manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
	if err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	transfers, allowances, err := openV4BracketPlans(ctx, st, cut, manifest, plans)
	if err != nil {
		return [32]byte{}, err
	}
	digest := v4CapacityPlanDigest(cut, manifest, plans, terminal)
	reserve := store.ReplayV4LegacyJobCapacity
	if current {
		reserve = store.StageV4JobCapacity
		if err := store.ReleaseV4AbortReserve(ctx, st, cut.JobID, 0); err != nil {
			return [32]byte{}, errors.WithStack(err)
		}
	}
	if err := reserve(ctx, st, cut.JobID, digest, allowances, terminal); err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	for i, transfer := range transfers {
		if _, err := transfer.StageHeader(); err != nil {
			return [32]byte{}, errors.WithStack(err)
		}
		if err := transfer.ReserveGeneration(plans[i].Capacity); err != nil {
			return [32]byte{}, errors.WithStack(err)
		}
	}
	return digest, nil
}

func checkV4TargetCapacity(ctx context.Context, st store.RaftControlMetadataStore, cut distribution.MigrationCut,
	plans []V4BracketPlan, terminal store.V4ControlCapacity, digest [32]byte,
) error {
	manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
	if err != nil || v4CapacityPlanDigest(cut, manifest, plans, terminal) != digest {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	transfers, allowances, err := openV4BracketPlans(ctx, st, cut, manifest, plans)
	if err != nil {
		return err
	}
	if err := store.CheckV4JobCapacity(ctx, st, cut.JobID, digest, allowances, terminal); err != nil {
		return errors.WithStack(err)
	}
	for i, transfer := range transfers {
		if err := transfer.CheckReservedProfile(plans[i].Capacity); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

func openV4BracketPlans(ctx context.Context, st store.RaftControlMetadataStore, cut distribution.MigrationCut,
	manifest distribution.MigrationV4Manifest, plans []V4BracketPlan,
) ([]*store.MigrationV4Transfer, []store.V4BracketCapacity, error) {
	var transfers []*store.MigrationV4Transfer
	var allowances []store.V4BracketCapacity
	for _, entry := range manifest.Entries() {
		if entry.Disposition != distribution.MigrationV4Export {
			continue
		}
		if len(transfers) == len(plans) {
			return nil, nil, errors.WithStack(store.ErrMigrationOwnership)
		}
		plan := plans[len(transfers)]
		transfer, err := openV4BracketPlan(ctx, st, cut, entry, plan)
		if err != nil {
			return nil, nil, err
		}
		control, err := transfer.BracketCapacity(plan.MaxPages)
		if err != nil {
			return nil, nil, errors.WithStack(err)
		}
		transfers = append(transfers, transfer)
		allowances = append(allowances, control)
	}
	if len(transfers) != len(plans) {
		return nil, nil, errors.WithStack(store.ErrMigrationOwnership)
	}
	slices.SortFunc(allowances, func(a, b store.V4BracketCapacity) int { return cmp.Compare(a.Bracket, b.Bracket) })
	return transfers, allowances, nil
}

func openV4BracketPlan(ctx context.Context, st store.RaftControlMetadataStore,
	cut distribution.MigrationCut, entry distribution.MigrationV4ManifestEntry, plan V4BracketPlan,
) (*store.MigrationV4Transfer, error) {
	var auth pb.MigrationV4AuthenticatedHeader
	if err := pb.UnmarshalMigrationV4(plan.Header, &auth); err != nil {
		return nil, errors.WithStack(err)
	}
	h := auth.GetHeader()
	if !matchesV4BracketPlan(h, cut, entry) || plan.Group != cut.TargetGroup {
		return nil, errors.WithStack(store.ErrMigrationOwnership)
	}
	authority := plan.Authority
	if authority.PageProfile == nil {
		return nil, errors.WithStack(store.ErrMigrationOwnership)
	}
	authority.PageProfile = func(ctx context.Context, digest [32]byte) (store.MigrationV4PageLimits, error) {
		profile, err := plan.Authority.PageProfile(ctx, digest)
		if err != nil {
			return profile, errors.WithStack(err)
		}
		if profile != plan.Profile {
			return profile, errors.WithStack(store.ErrMigrationOwnership)
		}
		return profile, nil
	}
	transfer, err := store.OpenMigrationV4Transfer(ctx, st, cut.TargetGroup, plan.Header, store.MigrationV4PageLimits{}, authority)
	return transfer, errors.WithStack(err)
}

func matchesV4BracketPlan(h *pb.MigrationV4JobHeader, cut distribution.MigrationCut, entry distribution.MigrationV4ManifestEntry) bool {
	return h.GetJobId() == cut.JobID && h.GetSourceGroupId() == cut.Source.GroupID && h.GetTargetGroupId() == cut.TargetGroup &&
		h.GetBracketId() == entry.BracketID && h.GetFencedCut() == cut.FenceTS && cut.FenceTS != 0 &&
		bytes.Equal(h.GetRouteStart(), cut.Source.Start) && bytes.Equal(h.GetRouteEnd(), cut.Source.End) &&
		bytes.Equal(h.GetPhysicalStart(), entry.Start) && bytes.Equal(h.GetPhysicalEnd(), entry.End)
}

func v4CapacityPlanDigest(cut distribution.MigrationCut, manifest distribution.MigrationV4Manifest,
	plans []V4BracketPlan, terminal store.V4ControlCapacity,
) [32]byte {
	raw := []byte("elastickv/migration/v4/target-capacity\x00")
	for _, value := range []uint64{cut.JobID, cut.Version, cut.FenceTS, cut.TargetWatermark, uint64(max(0, terminal.Records)), uint64(max(0, terminal.Bytes))} {
		raw = binary.BigEndian.AppendUint64(raw, value)
	}
	digest := manifest.Digest()
	raw = append(raw, digest[:]...)
	for _, plan := range plans {
		header := sha256.Sum256(plan.Header)
		raw = append(raw, header[:]...)
		raw = binary.BigEndian.AppendUint64(raw, plan.MaxPages)
		raw = binary.BigEndian.AppendUint64(raw, plan.Capacity.Rows)
		raw = binary.BigEndian.AppendUint64(raw, plan.Capacity.Bytes)
		for _, limit := range []int{plan.Profile.ScanRows, plan.Profile.Rows, plan.Profile.KeyBytes, plan.Profile.Bytes} {
			raw = binary.BigEndian.AppendUint64(raw, uint64(max(0, limit)))
		}
	}
	return sha256.Sum256(raw)
}
