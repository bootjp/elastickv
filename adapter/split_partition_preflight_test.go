package adapter

import (
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// Delay one configuration-bound ownership read after a real preflight export.
// The member still runs the ordinary Internal probe with its original deadline.
type delayedPreflightMember struct {
	*resplitAcceptanceClient
	t              *testing.T
	exportsAtStart int
	expired        error
}

func (m *delayedPreflightMember) ProbeMigrationState(ctx context.Context, req *pb.ProbeMigrationStateRequest, opts ...grpc.CallOption) (*pb.ProbeMigrationStateResponse, error) {
	if m.expired == nil && len(m.exports) > m.exportsAtStart && req.GetKind() == pb.MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_OWNERSHIP_APPLIED &&
		req.GetRequireConfigurationIndex() && req.GetTransferSizeGuardVersion() == store.MigrationTransferSizeGuardVersion {
		deadline, bounded := ctx.Deadline()
		require.True(m.t, bounded)
		require.LessOrEqual(m.t, time.Until(deadline), defaultSplitMigrationVoterProbeTimeout)
		<-ctx.Done()
		resp, err := m.resplitAcceptanceClient.ProbeMigrationState(ctx, req, opts...)
		require.ErrorIs(m.t, err, context.DeadlineExceeded)
		m.expired = err
		return resp, err
	}
	return m.resplitAcceptanceClient.ProbeMigrationState(ctx, req, opts...)
}

func TestMigrationResplitPreflightRecoversExpiredMemberProbe(t *testing.T) {
	r := newResplitAcceptanceRuntime(t)
	source := r.clients[1]
	member := &delayedPreflightMember{resplitAcceptanceClient: source, t: t}
	installed := false
	job := r.migrate(t, 1, 2, "m", func(job distribution.SplitJob) {
		if installed || job.TransferPreflightTS == 0 || job.TransferPreflightDone {
			return
		}
		installed = true
		member.exportsAtStart = len(source.exports)
		factory := r.server.splitApplyMemberFactory
		r.server.splitApplyMemberFactory = func(ctx context.Context, id uint64) (SplitMigrationApplyMemberSnapshot, error) {
			snapshot, err := factory(ctx, id)
			if err == nil && id == job.SourceGroupID {
				require.Len(t, snapshot.Members, 1)
				snapshot.Members[0].Client = member
			}
			return snapshot, err
		}
	})
	require.ErrorIs(t, member.expired, context.DeadlineExceeded)
	require.Greater(t, len(source.exports), member.exportsAtStart+1)
	require.True(t, proto.Equal(source.exports[member.exportsAtStart], source.exports[member.exportsAtStart+1]), "retry must replay the uncheckpointed page")
	require.True(t, job.TransferPreflightDone)
	r.read(t, "n", "original-n")
}

func TestMigrationResplitDoesNotWaitForOfflineHistoricalNonOwner(t *testing.T) {
	t.Parallel()
	r := newResplitAcceptanceRuntime(t)
	first := r.migrate(t, 1, 2, "m")
	before, err := r.server.catalog.Snapshot(t.Context())
	require.NoError(t, err)
	factory := r.server.splitApplyMemberFactory
	r.server.splitApplyMemberFactory = func(ctx context.Context, id uint64) (SplitMigrationApplyMemberSnapshot, error) {
		if id == 1 {
			return SplitMigrationApplyMemberSnapshot{}, errors.New("historical nonowner is offline")
		}
		return factory(ctx, id)
	}
	owner := r.ownership(t, 2)[0]
	_, err = r.client.SplitRange(t.Context(), &pb.SplitRangeRequest{RouteId: owner.RouteID, SplitKey: []byte("t"), ExpectedCatalogVersion: before.Version})
	require.NoError(t, err, "negative groups can reconcile the retained manifest after they return")
	for _, key := range []string{"n", "y"} {
		require.NoError(t, r.put(t, 2, key, "available", first.FenceTS+100))
		r.read(t, key, "available")
		require.Error(t, r.put(t, 1, key, "stale-owner", first.FenceTS+101))
		_, err := r.groups[1].Store.GetAt(t.Context(), []byte(key), ^uint64(0))
		require.ErrorIs(t, err, store.ErrKeyNotFound)
	}
}

func TestSplitRangeWithoutOwnershipDoesNotRequireMigrationProtocols(t *testing.T) {
	t.Parallel()
	server, version := seededDistributionServer(t)
	coordinator, ok := server.coordinator.(*distributionCoordinatorStub)
	require.True(t, ok)
	groups := map[uint64]*kv.ShardGroup{0: {}, 7: {Store: coordinator.store, Engine: ownershipRefreshEngine{}}}
	WithMigrationOwnershipRefresh(groups, func(context.Context) (MigrationOwnershipAttestor, error) {
		t.Fatal("ordinary split attempted ownership attestation")
		return nil, nil
	})(server)
	_, err := server.SplitRange(t.Context(), &pb.SplitRangeRequest{RouteId: 1, SplitKey: []byte("g"), ExpectedCatalogVersion: version})
	require.NoError(t, err)
}

func TestMigrationResplitRejectsUnsupportedMemberBeforeCatalogChange(t *testing.T) {
	t.Parallel()
	r := newResplitAcceptanceRuntime(t)
	first := r.migrate(t, 1, 2, "m")
	owner := r.ownership(t, 2)[0]
	before, err := r.server.catalog.Snapshot(t.Context())
	require.NoError(t, err)
	indices := make(map[uint64]uint64)
	for id, client := range r.clients {
		proposer, ok := client.internal.migrationProposer.(*ownershipRuntimeProposer)
		require.True(t, ok)
		indices[id] = proposer.index
	}
	r.clients[2].internal.migrationPartitionProtocolReady = func() bool { return false }
	_, err = r.client.SplitRange(t.Context(), &pb.SplitRangeRequest{RouteId: owner.RouteID, SplitKey: []byte("t"), ExpectedCatalogVersion: before.Version})
	require.Error(t, err)
	after, err := r.server.catalog.Snapshot(t.Context())
	require.NoError(t, err)
	require.Equal(t, before.Version, after.Version)
	require.Equal(t, before.Routes, after.Routes)
	for id, client := range r.clients {
		proposer, ok := client.internal.migrationProposer.(*ownershipRuntimeProposer)
		require.True(t, ok)
		require.Equal(t, indices[id], proposer.index, "all static checks must precede even namespace activation")
	}
	require.NoError(t, r.put(t, 2, "n", "retained", first.FenceTS+10))
	r.read(t, "n", "retained")
	_, exists, err := r.server.catalog.OwnershipPartitionAt(t.Context(), owner.RouteID, owner.DescriptorHash, after.ReadTS)
	require.NoError(t, err)
	require.False(t, exists)
}
