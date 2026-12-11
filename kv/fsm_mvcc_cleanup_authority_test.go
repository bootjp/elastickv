package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

type unexpectedExactCleanupStore struct {
	store.MVCCStore
}

func (*unexpectedExactCleanupStore) ApplyMVCCCleanupPlan(context.Context, store.CleanupVersionsOptions, store.MVCCCleanupPlan) (store.CleanupVersionsResult, error) {
	panic("exact cleanup reached store without cutover proof")
}

func TestExactCleanupReplayRequiresCutover(t *testing.T) {
	hold := store.MVCCHistoryHold{Source: store.MigrationCaptureIdentity{SourceGroupID: 2, JobID: 9}, ConfigurationIndex: 1}
	req := &pb.CleanupMigrationRequest{JobId: 9, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		KeyFamily: distribution.MigrationFamilyUser, RangeStart: []byte("a"), RangeEnd: []byte("b"),
		RouteStart: []byte("a"), RouteEnd: []byte("b")}
	raw, err := proto.Marshal(req)
	require.NoError(t, err)
	scope, err := MigrationCleanupHistoryScope(req)
	require.NoError(t, err)
	for _, test := range []struct {
		name    string
		scope   []byte
		request []byte
		want    error
	}{
		{"unscoped history frame", nil, nil, store.ErrMigrationCleanupCutover},
		{"missing retirement proof", scope[:], raw, store.ErrVersionRetirementUnavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			fsm := &kvFSM{store: &unexpectedExactCleanupStore{store.NewMVCCStore()}, shardGroupID: 2,
				mvccActivationAuthorizer:   func(context.Context, MVCCActivationCommand) error { return nil },
				pendingNativeConfiguration: &raftengine.NativeConfiguration{Index: 1, Voters: []uint64{1}}}
			frame, err := marshalMVCCHistory(mvccHistoryCommand{Cleanup: &store.MVCCCleanupPlan{Hold: hold, Scope: test.scope}, CleanupRequest: test.request})
			require.NoError(t, err)
			halt := haltApplyOf(fsm.Apply(frame))
			require.True(t, errors.Is(halt, ErrMigrationCleanupApply), "%v", halt)
			require.ErrorIs(t, halt, test.want)
		})
	}
}
