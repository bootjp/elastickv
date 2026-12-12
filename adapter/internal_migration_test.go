package adapter

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	internalutil "github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/fskeys"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type mockInternalLeader struct {
	raftengine.LeaderView
}

func (mockInternalLeader) State() raftengine.State {
	return raftengine.StateLeader
}

func (mockInternalLeader) Leader() raftengine.LeaderInfo {
	return raftengine.LeaderInfo{ID: "n1", Address: "127.0.0.1:50051"}
}

func (mockInternalLeader) VerifyLeader(context.Context) error {
	return nil
}

func (mockInternalLeader) LinearizableRead(context.Context) (uint64, error) {
	return 1, nil
}

type recordingInternalLeader struct {
	mockInternalLeader
	linearizableReadErr   error
	linearizableReadCalls int
	verifyLeaderCalls     int
}

func (l *recordingInternalLeader) VerifyLeader(context.Context) error {
	l.verifyLeaderCalls++
	return nil
}

func (l *recordingInternalLeader) LinearizableRead(context.Context) (uint64, error) {
	l.linearizableReadCalls++
	return 7, l.linearizableReadErr
}

type applyingMigrationProposer struct {
	fsm   raftengine.StateMachine
	calls uint64
	index uint64
}

func (p *applyingMigrationProposer) Propose(_ context.Context, data []byte) (*raftengine.ProposalResult, error) {
	p.calls++
	p.index++
	if aware, ok := p.fsm.(raftengine.ApplyIndexAware); ok {
		aware.SetApplyIndex(p.index)
	}
	return &raftengine.ProposalResult{
		CommitIndex: p.index,
		Response:    p.fsm.Apply(data),
	}, nil
}

func (p *applyingMigrationProposer) ProposeAdmin(ctx context.Context, data []byte) (*raftengine.ProposalResult, error) {
	return p.Propose(ctx, data)
}

type captureExportRangeVersionsStream struct {
	grpc.ServerStream
	ctx       context.Context
	responses []*pb.ExportRangeVersionsResponse
}

const (
	testExportCursorTagEmitted byte = iota
	testExportCursorTagScanned
	testExportCursorTagPrunedKey
	testExportCursorTagSkippedKey
)

func (s *captureExportRangeVersionsStream) Context() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}

func (s *captureExportRangeVersionsStream) Send(resp *pb.ExportRangeVersionsResponse) error {
	s.responses = append(s.responses, resp)
	return nil
}

func encodeTestExportCursor(key []byte, commitTS uint64, tag byte) []byte {
	var out []byte
	out = binary.AppendUvarint(out, uint64(len(key)))
	out = append(out, key...)
	out = binary.AppendUvarint(out, commitTS)
	out = append(out, tag)
	return out
}

func testPrefixScanEnd(prefix []byte) []byte {
	out := append([]byte(nil), prefix...)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] != 0xFF {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

func TestInternalExportRangeVersionsUsesStoreAndRouteFilter(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("va"), 10, 0))
	require.NoError(t, st.PutAt(ctx, []byte("z"), []byte("vz"), 10, 0))
	require.NoError(t, st.PutAt(ctx, []byte("!txn|int|a"), []byte("intent"), 10, 0))
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(st))
	stream := &captureExportRangeVersionsStream{ctx: ctx}

	err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		MaxCommitTs:          20,
		RouteStart:           []byte("a"),
		RouteEnd:             []byte("b"),
		KeyFamily:            distribution.MigrationFamilyUser,
		ExcludeKnownInternal: true,
		RangeStart:           []byte(""),
		RangeEnd:             []byte("z"),
		MaxScannedBytes:      1 << 20,
		ExcludePrefixes:      [][]byte{[]byte("!custom|")},
	}, stream)
	require.NoError(t, err)
	require.Len(t, stream.responses, 1)
	require.True(t, stream.responses[0].GetDone())
	require.Empty(t, stream.responses[0].GetNextCursor())
	require.Equal(t, []*pb.MVCCVersion{
		{Key: []byte("a"), CommitTs: 10, Value: []byte("va"), KeyFamily: distribution.MigrationFamilyUser},
	}, stream.responses[0].GetVersions())
}

func TestInternalExportRangeVersionsExcludesPeerLocalChunkBlobsFromUserFamily(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	var digest [32]byte
	digest[0] = 0xab
	blobKey := s3keys.ChunkBlobKey(digest)
	require.NoError(t, st.PutAt(ctx, blobKey, []byte("peer-local"), 10, 0))
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(st))
	stream := &captureExportRangeVersionsStream{ctx: ctx}

	err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		MaxCommitTs:     20,
		RouteStart:      []byte(s3keys.ChunkBlobPrefix),
		RouteEnd:        []byte("!s4|"),
		KeyFamily:       distribution.MigrationFamilyUser,
		RangeStart:      []byte(s3keys.ChunkBlobPrefix),
		RangeEnd:        testPrefixScanEnd([]byte(s3keys.ChunkBlobPrefix)),
		MaxScannedBytes: 1 << 20,
	}, stream)
	require.NoError(t, err)
	require.Len(t, stream.responses, 1)
	require.True(t, stream.responses[0].GetDone())
	require.Empty(t, stream.responses[0].GetVersions())
}

func TestInternalExportRangeVersionsRejectsLegacyListAlias(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	userKey := []byte("target-list")
	key := store.LegacyListMetaDeltaKey(userKey, 10, 0)
	value := store.MarshalListMetaDelta(store.ListMetaDelta{LenDelta: 1})
	require.NoError(t, st.PutAt(ctx, key, value, 10, 0))
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(st))
	stream := &captureExportRangeVersionsStream{ctx: ctx}

	err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		MaxCommitTs:     20,
		RouteStart:      []byte("target"),
		RouteEnd:        []byte("target-list\x00"),
		KeyFamily:       distribution.MigrationFamilyLegacyListMetaDelta,
		RangeStart:      []byte(store.LegacyListMetaDeltaPrefix),
		RangeEnd:        testPrefixScanEnd([]byte(store.LegacyListMetaDeltaPrefix)),
		MaxScannedBytes: 1 << 20,
	}, stream)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Empty(t, stream.responses)
}

func TestInternalExportRangeVersionsUsesAppliedReadFence(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	require.NoError(t, st.PutAt(ctx, []byte("a"), []byte("va"), 10, 0))
	leader := &recordingInternalLeader{}
	internal := NewInternalWithEngine(nil, leader, nil, nil, WithInternalStore(st))
	stream := &captureExportRangeVersionsStream{ctx: ctx}

	err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		MaxCommitTs:     20,
		RouteStart:      []byte("a"),
		RouteEnd:        []byte("b"),
		KeyFamily:       distribution.MigrationFamilyUser,
		RangeStart:      []byte("a"),
		RangeEnd:        []byte("b"),
		MaxScannedBytes: 1 << 20,
	}, stream)
	require.NoError(t, err)
	require.Equal(t, 1, leader.linearizableReadCalls)
	require.Zero(t, leader.verifyLeaderCalls)
	require.Len(t, stream.responses, 1)
	require.True(t, stream.responses[0].GetDone())
}

func TestInternalExportRangeVersionsFailsClosedWhenAppliedReadFenceFails(t *testing.T) {
	t.Parallel()

	leader := &recordingInternalLeader{linearizableReadErr: context.Canceled}
	internal := NewInternalWithEngine(nil, leader, nil, nil, WithInternalStore(store.NewMVCCStore()))
	stream := &captureExportRangeVersionsStream{ctx: context.Background()}

	err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		MaxCommitTs:     20,
		RouteStart:      []byte("a"),
		RouteEnd:        []byte("b"),
		KeyFamily:       distribution.MigrationFamilyUser,
		RangeStart:      []byte("a"),
		RangeEnd:        []byte("b"),
		MaxScannedBytes: 1 << 20,
	}, stream)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, leader.linearizableReadCalls)
	require.Empty(t, stream.responses)
}

func TestInternalExportRangeVersionsRejectsUnboundedExport(t *testing.T) {
	t.Parallel()

	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(store.NewMVCCStore()))
	stream := &captureExportRangeVersionsStream{ctx: context.Background()}

	err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		KeyFamily: distribution.MigrationFamilyUser,
	}, stream)
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	stream = &captureExportRangeVersionsStream{ctx: context.Background()}
	err = internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		MaxCommitTs: 20,
		KeyFamily:   distribution.MigrationFamilyUser,
	}, stream)
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	stream = &captureExportRangeVersionsStream{ctx: context.Background()}
	err = internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		MaxCommitTs: 20,
		KeyFamily:   distribution.MigrationFamilyUser,
		RangeStart:  []byte("a"),
		RangeEnd:    []byte("b"),
	}, stream)
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestInternalExportRangeVersionsUsesDecodedS3BucketRouteFilter(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(st))

	for _, tc := range []struct {
		name       string
		family     uint32
		prefix     string
		keyFor     func(string) []byte
		value      []byte
		routeStart []byte
		routeEnd   []byte
	}{
		{
			name:       "bucket meta",
			family:     distribution.MigrationFamilyS3BucketMeta,
			prefix:     s3keys.BucketMetaPrefix,
			keyFor:     s3keys.BucketMetaKey,
			value:      []byte("meta"),
			routeStart: s3keys.RoutePrefixForBucketAnyGeneration("bucket-b"),
			routeEnd:   testPrefixScanEnd(s3keys.RoutePrefixForBucketAnyGeneration("bucket-b")),
		},
		{
			name:       "bucket generation",
			family:     distribution.MigrationFamilyS3BucketGeneration,
			prefix:     s3keys.BucketGenerationPrefix,
			keyFor:     s3keys.BucketGenerationKey,
			value:      []byte("generation"),
			routeStart: s3keys.RoutePrefixForBucketAnyGeneration("bucket-b"),
			routeEnd:   testPrefixScanEnd(s3keys.RoutePrefixForBucketAnyGeneration("bucket-b")),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			inRouteKey := tc.keyFor("bucket-b")
			outRouteKey := tc.keyFor("bucket-a")
			require.NoError(t, st.PutAt(ctx, inRouteKey, tc.value, 10, 0))
			require.NoError(t, st.PutAt(ctx, outRouteKey, []byte("skip"), 10, 0))

			stream := &captureExportRangeVersionsStream{ctx: ctx}
			err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
				MaxCommitTs:     20,
				RouteStart:      tc.routeStart,
				RouteEnd:        tc.routeEnd,
				KeyFamily:       tc.family,
				RangeStart:      []byte(tc.prefix),
				RangeEnd:        testPrefixScanEnd([]byte(tc.prefix)),
				MaxScannedBytes: 1 << 20,
			}, stream)
			require.NoError(t, err)
			require.Len(t, stream.responses, 1)
			require.Equal(t, []*pb.MVCCVersion{
				{Key: inRouteKey, CommitTs: 10, Value: tc.value, KeyFamily: tc.family},
			}, stream.responses[0].GetVersions())
		})
	}
}

func TestInternalExportRangeVersionsDecodedS3MixedRoutePreservesRawRangeMatches(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(st))

	inRouteKey := s3keys.BucketMetaKey("bucket-z")
	rawRangeKey := s3keys.BucketMetaKey("bucket-a")
	require.NoError(t, st.PutAt(ctx, inRouteKey, []byte("meta-z"), 10, 0))
	require.NoError(t, st.PutAt(ctx, rawRangeKey, []byte("meta-a"), 10, 0))

	stream := &captureExportRangeVersionsStream{ctx: ctx}
	err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		MaxCommitTs:     20,
		RouteStart:      s3keys.RoutePrefixForBucketAnyGeneration("bucket-z"),
		RouteEnd:        []byte{},
		KeyFamily:       distribution.MigrationFamilyS3BucketMeta,
		RangeStart:      []byte(s3keys.BucketMetaPrefix),
		RangeEnd:        testPrefixScanEnd([]byte(s3keys.BucketMetaPrefix)),
		MaxScannedBytes: 1 << 20,
	}, stream)
	require.NoError(t, err)
	require.Len(t, stream.responses, 1)
	require.Equal(t, []*pb.MVCCVersion{
		{Key: rawRangeKey, CommitTs: 10, Value: []byte("meta-a"), KeyFamily: distribution.MigrationFamilyS3BucketMeta},
		{Key: inRouteKey, CommitTs: 10, Value: []byte("meta-z"), KeyFamily: distribution.MigrationFamilyS3BucketMeta},
	}, stream.responses[0].GetVersions())
}

func TestInternalExportRangeVersionsSkipsS3BucketAuxiliaryForNonOwnerRouteSlice(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(st))

	const bucket = "bucket-b"
	for _, tc := range []struct {
		name   string
		family uint32
		prefix string
		key    []byte
		value  []byte
	}{
		{
			name:   "bucket meta",
			family: distribution.MigrationFamilyS3BucketMeta,
			prefix: s3keys.BucketMetaPrefix,
			key:    s3keys.BucketMetaKey(bucket),
			value:  []byte("meta"),
		},
		{
			name:   "bucket generation",
			family: distribution.MigrationFamilyS3BucketGeneration,
			prefix: s3keys.BucketGenerationPrefix,
			key:    s3keys.BucketGenerationKey(bucket),
			value:  []byte("generation"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, st.PutAt(ctx, tc.key, tc.value, 10, 0))

			stream := &captureExportRangeVersionsStream{ctx: ctx}
			err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
				MaxCommitTs:     20,
				RouteStart:      s3keys.RouteKey(bucket, 7, "m"),
				RouteEnd:        s3keys.RouteKey(bucket, 7, "z"),
				KeyFamily:       tc.family,
				RangeStart:      []byte(tc.prefix),
				RangeEnd:        testPrefixScanEnd([]byte(tc.prefix)),
				MaxScannedBytes: 1 << 20,
			}, stream)
			require.NoError(t, err)
			require.Len(t, stream.responses, 1)
			require.Empty(t, stream.responses[0].GetVersions())
		})
	}
}

func TestInternalExportRangeVersionsPreservesS3BucketRawRouteMatches(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(st))

	key := s3keys.BucketMetaKey("bucket-raw")
	require.NoError(t, st.PutAt(ctx, key, []byte("meta"), 10, 0))

	stream := &captureExportRangeVersionsStream{ctx: ctx}
	err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		MaxCommitTs:     20,
		RouteStart:      []byte("!s3|"),
		RouteEnd:        nil,
		KeyFamily:       distribution.MigrationFamilyS3BucketMeta,
		RangeStart:      []byte(s3keys.BucketMetaPrefix),
		RangeEnd:        testPrefixScanEnd([]byte(s3keys.BucketMetaPrefix)),
		MaxScannedBytes: 1 << 20,
	}, stream)
	require.NoError(t, err)
	require.Len(t, stream.responses, 1)
	require.Equal(t, []*pb.MVCCVersion{
		{Key: key, CommitTs: 10, Value: []byte("meta"), KeyFamily: distribution.MigrationFamilyS3BucketMeta},
	}, stream.responses[0].GetVersions())
}

func TestInternalExportRangeVersionsUsesPartitionResolverGroup(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	resolver := NewSQSPartitionResolver(map[string][]uint64{
		"orders.fifo": {10, 11},
	})
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil,
		WithInternalStore(st),
		WithInternalMigrationExportRouting(11, resolver),
	)

	p0 := sqsPartitionedMsgDataKey("orders.fifo", 0, 1, "msg-0")
	p1 := sqsPartitionedMsgDataKey("orders.fifo", 1, 1, "msg-1")
	unknown := sqsPartitionedMsgDataKey("unknown.fifo", 0, 1, "msg-unknown")
	require.NoError(t, st.PutAt(ctx, p0, []byte("p0"), 10, 0))
	require.NoError(t, st.PutAt(ctx, p1, []byte("p1"), 10, 0))
	require.NoError(t, st.PutAt(ctx, unknown, []byte("unknown"), 10, 0))

	stream := &captureExportRangeVersionsStream{ctx: ctx}
	prefix := []byte(SqsPartitionedMsgDataPrefix)
	err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		MaxCommitTs:     20,
		KeyFamily:       distribution.MigrationFamilySQSPartitionedMessageData,
		RouteStart:      []byte("!sqs|route|global"),
		RouteEnd:        testPrefixScanEnd([]byte("!sqs|route|global")),
		RangeStart:      prefix,
		RangeEnd:        testPrefixScanEnd(prefix),
		MaxScannedBytes: 1 << 20,
	}, stream)
	require.NoError(t, err)
	require.Len(t, stream.responses, 1)
	require.Equal(t, []*pb.MVCCVersion{
		{Key: p1, CommitTs: 10, Value: []byte("p1"), KeyFamily: distribution.MigrationFamilySQSPartitionedMessageData},
	}, stream.responses[0].GetVersions())
}

func TestInternalExportRangeVersionsResolvesTxnWrappedPartitionedSQSKeysByEmbeddedOwner(t *testing.T) {
	t.Parallel()

	wrapWithStartTS := func(prefix string, userKey []byte) []byte {
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], 77)
		key := append([]byte(prefix), userKey...)
		return append(key, raw[:]...)
	}
	cases := []struct {
		name   string
		family uint32
		prefix []byte
		wrap   func([]byte) []byte
	}{
		{
			name:   "intent",
			family: distribution.MigrationFamilyTxnIntent,
			prefix: []byte("!txn|int|"),
			wrap: func(userKey []byte) []byte {
				return append([]byte("!txn|int|"), userKey...)
			},
		},
		{
			name:   "commit",
			family: distribution.MigrationFamilyTxnCommit,
			prefix: []byte("!txn|cmt|"),
			wrap: func(userKey []byte) []byte {
				return wrapWithStartTS("!txn|cmt|", userKey)
			},
		},
		{
			name:   "rollback",
			family: distribution.MigrationFamilyTxnRollback,
			prefix: []byte("!txn|rb|"),
			wrap: func(userKey []byte) []byte {
				return wrapWithStartTS("!txn|rb|", userKey)
			},
		},
		{
			name:   "success",
			family: distribution.MigrationFamilyTxnSuccess,
			prefix: []byte("!txn|ok|"),
			wrap: func(userKey []byte) []byte {
				return kv.TxnSuccessMarkerKey(userKey, 77, 88, []byte("primary"))
			},
		},
		{
			name:   "meta",
			family: distribution.MigrationFamilyTxnMeta,
			prefix: []byte(kv.TxnMetaPrefix),
			wrap: func(userKey []byte) []byte {
				return append([]byte(kv.TxnMetaPrefix), userKey...)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			st := store.NewMVCCStore()
			resolver := NewSQSPartitionResolver(map[string][]uint64{
				"orders.fifo": {10, 11},
			})
			internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil,
				WithInternalStore(st),
				WithInternalMigrationExportRouting(11, resolver),
			)

			p0 := tc.wrap(sqsPartitionedMsgDataKey("orders.fifo", 0, 1, "msg-0"))
			p1 := tc.wrap(sqsPartitionedMsgDataKey("orders.fifo", 1, 1, "msg-1"))
			unknown := tc.wrap(sqsPartitionedMsgDataKey("unknown.fifo", 0, 1, "msg-unknown"))
			require.NoError(t, st.PutAt(ctx, p0, []byte("p0"), 10, 0))
			require.NoError(t, st.PutAt(ctx, p1, []byte("p1"), 10, 0))
			require.NoError(t, st.PutAt(ctx, unknown, []byte("unknown"), 10, 0))

			stream := &captureExportRangeVersionsStream{ctx: ctx}
			err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
				MaxCommitTs:     20,
				KeyFamily:       tc.family,
				RouteStart:      []byte("!sqs|route|global"),
				RouteEnd:        testPrefixScanEnd([]byte("!sqs|route|global")),
				RangeStart:      tc.prefix,
				RangeEnd:        testPrefixScanEnd(tc.prefix),
				MaxScannedBytes: 1 << 20,
			}, stream)
			require.NoError(t, err)
			require.Len(t, stream.responses, 1)
			require.Equal(t, []*pb.MVCCVersion{
				{Key: p1, CommitTs: 10, Value: []byte("p1"), KeyFamily: tc.family},
			}, stream.responses[0].GetVersions())
		})
	}
}

func TestInternalExportRangeVersionsDerivesFilesystemChunkScanBoundsFromRouteBounds(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(st))

	routeKey := fskeys.ChunkRouteKey(10, 20)
	inRouteChunk := fskeys.ChunkKey(10, 20, 3)
	outRouteChunk := fskeys.ChunkKey(10, 21, 3)
	require.NoError(t, st.PutAt(ctx, inRouteChunk, []byte("chunk"), 10, 0))
	require.NoError(t, st.PutAt(ctx, outRouteChunk, []byte("skip"), 10, 0))

	stream := &captureExportRangeVersionsStream{ctx: ctx}
	err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		MaxCommitTs:     20,
		RouteStart:      routeKey,
		RouteEnd:        testPrefixScanEnd(routeKey),
		KeyFamily:       distribution.MigrationFamilyFilesystemChunk,
		RangeStart:      routeKey,
		RangeEnd:        testPrefixScanEnd(routeKey),
		MaxScannedBytes: 1 << 20,
	}, stream)
	require.NoError(t, err)
	require.Len(t, stream.responses, 1)
	require.Equal(t, []*pb.MVCCVersion{
		{Key: inRouteChunk, CommitTs: 10, Value: []byte("chunk"), KeyFamily: distribution.MigrationFamilyFilesystemChunk},
	}, stream.responses[0].GetVersions())
}

func TestInternalExportRangeVersionsDerivesFilesystemUsageScanBoundsFromRouteBounds(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(st))

	routeKey := fskeys.ChunkRouteKey(10, 20)
	inRouteUsage := fskeys.UsageRouteKey(routeKey)
	outRouteUsage := fskeys.UsageRouteKey(fskeys.ChunkRouteKey(10, 21))
	require.NoError(t, st.PutAt(ctx, inRouteUsage, []byte("usage"), 10, 0))
	require.NoError(t, st.PutAt(ctx, outRouteUsage, []byte("skip"), 10, 0))

	stream := &captureExportRangeVersionsStream{ctx: ctx}
	err := internal.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		MaxCommitTs:     20,
		RouteStart:      routeKey,
		RouteEnd:        testPrefixScanEnd(routeKey),
		KeyFamily:       distribution.MigrationFamilyFilesystemUsage,
		RangeStart:      routeKey,
		RangeEnd:        testPrefixScanEnd(routeKey),
		MaxScannedBytes: 1 << 20,
	}, stream)
	require.NoError(t, err)
	require.Len(t, stream.responses, 1)
	require.Equal(t, []*pb.MVCCVersion{
		{Key: inRouteUsage, CommitTs: 10, Value: []byte("usage"), KeyFamily: distribution.MigrationFamilyFilesystemUsage},
	}, stream.responses[0].GetVersions())
}

func TestInternalImportRangeVersionsAppliesStoreBatch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	clock := kv.NewHLC()
	proposer := &applyingMigrationProposer{
		fsm: kv.NewKvFSMWithHLC(st, clock),
	}
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, clock, nil,
		WithInternalStore(st),
		WithInternalMigrationProposer(proposer),
		WithInternalMigrationImportGate(func(context.Context) error { return nil }),
	)
	activateInternalMigrationTestNamespace(t, internal, proposer)
	before := proposer.calls

	resp, err := internal.ImportRangeVersions(ctx, &pb.ImportRangeVersionsRequest{
		JobId:     7,
		BracketId: 3,
		BatchSeq:  1,
		Cursor:    []byte("cursor-1"),
		Versions: []*pb.MVCCVersion{
			{Key: []byte("k"), CommitTs: 30, Value: []byte("v"), ExpireAt: 100},
		},
	})
	require.NoError(t, err)
	require.Equal(t, []byte("cursor-1"), resp.GetAckedCursor())
	require.Equal(t, before+1, proposer.calls)

	staged := distribution.MigrationStagedDataKey(7, []byte("k"))
	got, err := st.GetAt(ctx, staged, 30)
	require.NoError(t, err)
	require.Equal(t, []byte("v"), got)
	_, err = st.GetAt(ctx, []byte("k"), 30)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	floor, err := st.MigrationHLCFloor(ctx, 7)
	require.NoError(t, err)
	require.Equal(t, uint64(30), floor)
	require.GreaterOrEqual(t, clock.Current(), uint64(30))
}

func TestInternalImportRangeVersionsRejectsWhenOpcodeGateClosed(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	clock := kv.NewHLC()
	proposer := &applyingMigrationProposer{
		fsm: kv.NewKvFSMWithHLC(st, clock),
	}
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, clock, nil,
		WithInternalStore(st),
		WithInternalMigrationProposer(proposer),
		WithInternalMigrationImportGate(func(context.Context) error {
			return status.Error(codes.FailedPrecondition, "migration import disabled for test")
		}),
	)

	resp, err := internal.ImportRangeVersions(ctx, &pb.ImportRangeVersionsRequest{
		JobId:     7,
		BracketId: 3,
		BatchSeq:  1,
		Cursor:    []byte("cursor-1"),
		Versions: []*pb.MVCCVersion{
			{Key: []byte("k"), CommitTs: 30, Value: []byte("v")},
		},
	})
	require.Nil(t, resp)
	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Equal(t, uint64(0), proposer.calls)
}

func TestInternalImportRangeVersionsRejectsMissingIdentifiers(t *testing.T) {
	t.Parallel()

	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil,
		WithInternalMigrationProposer(&applyingMigrationProposer{}),
	)

	_, err := internal.ImportRangeVersions(context.Background(), &pb.ImportRangeVersionsRequest{
		BracketId: 1,
		BatchSeq:  1,
	})
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = internal.ImportRangeVersions(context.Background(), &pb.ImportRangeVersionsRequest{
		JobId:    1,
		BatchSeq: 1,
	})
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestInternalPromoteStagedVersionsRejectsWhenOpcodeGateClosed(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	clock := kv.NewHLC()
	proposer := &applyingMigrationProposer{
		fsm: kv.NewKvFSMWithHLC(st, clock),
	}
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, clock, nil,
		WithInternalStore(st),
		WithInternalMigrationProposer(proposer),
		WithInternalMigrationPromoteGate(func(context.Context) error {
			return status.Error(codes.FailedPrecondition, "migration promote disabled for test")
		}),
	)

	resp, err := internal.PromoteStagedVersions(ctx, &pb.PromoteStagedVersionsRequest{
		JobId:       7,
		MaxVersions: 10,
	})
	require.Nil(t, resp)
	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Equal(t, uint64(0), proposer.calls)
}

func TestInternalPromoteStagedVersionsRejectsInvalidCursorBeforePropose(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		cursor []byte
	}{
		{name: "malformed cursor", cursor: []byte{0xff}},
		{
			name:   "cursor outside job staged prefix",
			cursor: encodeTestExportCursor(distribution.MigrationStagedDataKey(8, []byte("k")), 30, testExportCursorTagEmitted),
		},
		{
			name:   "scanned cursor inside staged prefix",
			cursor: encodeTestExportCursor(distribution.MigrationStagedDataKey(7, []byte("k")), 31, testExportCursorTagScanned),
		},
		{
			name:   "pruned-key cursor inside staged prefix",
			cursor: encodeTestExportCursor(distribution.MigrationStagedDataKey(7, []byte("k")), 32, testExportCursorTagPrunedKey),
		},
		{
			name:   "skipped-key cursor inside staged prefix",
			cursor: encodeTestExportCursor(distribution.MigrationStagedDataKey(7, []byte("k")), 33, testExportCursorTagSkippedKey),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			st := store.NewMVCCStore()
			clock := kv.NewHLC()
			proposer := &applyingMigrationProposer{
				fsm: kv.NewKvFSMWithHLC(st, clock),
			}
			internal := NewInternalWithEngine(nil, mockInternalLeader{}, clock, nil,
				WithInternalStore(st),
				WithInternalMigrationProposer(proposer),
				WithInternalMigrationPromoteGate(func(context.Context) error { return nil }),
			)

			resp, err := internal.PromoteStagedVersions(ctx, &pb.PromoteStagedVersionsRequest{
				JobId:       7,
				Cursor:      tc.cursor,
				MaxVersions: 10,
			})
			require.Nil(t, resp)
			require.Error(t, err)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			require.ErrorContains(t, err, store.ErrInvalidExportCursor.Error())
			require.Equal(t, uint64(0), proposer.calls)
		})
	}
}

func TestInternalPromotionRequiresBracketProofForStagedRow(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	clock := kv.NewHLC()
	proposer := &applyingMigrationProposer{
		fsm: kv.NewKvFSMWithHLC(st, clock),
	}
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, clock, nil,
		WithInternalStore(st),
		WithInternalMigrationProposer(proposer),
		WithInternalMigrationPromoteGate(func(context.Context) error { return nil }),
	)
	activateInternalMigrationTestNamespace(t, internal, proposer)
	before := proposer.calls

	staged := distribution.MigrationStagedDataKey(7, []byte("k"))
	require.NoError(t, st.PutAt(ctx, staged, []byte("v"), 30, 0))

	resp, err := internal.PromoteStagedVersions(ctx, &pb.PromoteStagedVersionsRequest{
		JobId:       7,
		MaxVersions: 10,
	})
	require.Nil(t, resp)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Equal(t, before, proposer.calls)
	_, err = st.GetAt(ctx, []byte("k"), 30)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	got, err := st.GetAt(ctx, staged, 30)
	require.NoError(t, err)
	require.Equal(t, []byte("v"), got)
}

// Storage accepts values well past the internal gRPC message limit, and the
// store's byte budget is only consulted after a version has been appended, so
// one oversized row can land in an otherwise bounded export page. Sending it
// fails with ResourceExhausted, and so does every retry of the same cursor:
// the bracket stalls forever on an error that never names the row. The export
// must refuse the page and say which key is too large.
func TestInternalExportRangeVersionsRefusesOversizedPage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	huge := bytes.Repeat([]byte{'x'}, internalutil.GRPCMaxMessageBytes+1)
	require.NoError(t, st.PutAt(ctx, []byte("a"), huge, 10, 0))
	srv := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(st))
	stream := &captureExportRangeVersionsStream{ctx: ctx}

	err := srv.ExportRangeVersions(&pb.ExportRangeVersionsRequest{
		MaxCommitTs: 20,
		RouteStart:  []byte("a"),
		RouteEnd:    []byte("b"),
		KeyFamily:   distribution.MigrationFamilyUser,
		RangeStart:  []byte("a"),
		RangeEnd:    []byte("b"),
	}, stream)

	require.Error(t, err)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, err.Error(), `"a"`)
	require.Empty(t, stream.responses, "an unsendable page must not be sent")
}

func TestInternalApplyTargetStagedReadinessBypassesOpcodeGateForSafetyGuard(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	proposer := &applyingMigrationProposer{
		fsm: kv.NewKvFSMWithHLC(st, nil),
	}
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil,
		WithInternalStore(st),
		WithInternalMigrationProposer(proposer),
		WithInternalMigrationPromoteGate(func(context.Context) error {
			return status.Error(codes.FailedPrecondition, "migration opcode disabled for test")
		}),
	)
	activateInternalMigrationTestNamespace(t, internal, proposer)
	before := proposer.calls

	resp, err := internal.ApplyTargetStagedReadiness(ctx, &pb.TargetStagedReadinessRequest{
		JobId:                  9,
		RouteStart:             []byte("a"),
		RouteEnd:               []byte("z"),
		ExpectedCutoverVersion: 3,
		MigrationJobId:         7,
		MinWriteTsExclusive:    100,
		Armed:                  true,
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, before+1, proposer.calls)

	reader, ok := st.(store.MigrationTargetReadinessReader)
	require.True(t, ok)
	states, err := reader.MigrationTargetReadinessStates(ctx)
	require.NoError(t, err)
	require.Equal(t, []store.TargetStagedReadinessState{{
		JobID:                  9,
		RouteStart:             []byte("a"),
		RouteEnd:               []byte("z"),
		ExpectedCutoverVersion: 3,
		MigrationJobID:         7,
		MinWriteTSExclusive:    100,
		Armed:                  true,
	}}, states)
}

func TestInternalApplyTargetStagedReadinessProposesThroughRaft(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	clock := kv.NewHLC()
	proposer := &applyingMigrationProposer{
		fsm: kv.NewKvFSMWithHLC(st, nil),
	}
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, clock, nil,
		WithInternalStore(st),
		WithInternalMigrationProposer(proposer),
		WithInternalMigrationPromoteGate(func(context.Context) error { return nil }),
	)
	activateInternalMigrationTestNamespace(t, internal, proposer)
	before := proposer.calls

	_, err := internal.ApplyTargetStagedReadiness(ctx, &pb.TargetStagedReadinessRequest{
		JobId:                  9,
		RouteStart:             []byte("a"),
		RouteEnd:               []byte("z"),
		ExpectedCutoverVersion: 3,
		MigrationJobId:         7,
		MinWriteTsExclusive:    100,
		Armed:                  true,
	})
	require.NoError(t, err)
	require.Equal(t, before+1, proposer.calls)
	require.Equal(t, uint64(100), st.LastCommitTS())
	require.GreaterOrEqual(t, clock.Current(), uint64(100))

	reader, ok := st.(store.MigrationTargetReadinessReader)
	require.True(t, ok)
	states, err := reader.MigrationTargetReadinessStates(ctx)
	require.NoError(t, err)
	require.Equal(t, []store.TargetStagedReadinessState{{
		JobID:                  9,
		RouteStart:             []byte("a"),
		RouteEnd:               []byte("z"),
		ExpectedCutoverVersion: 3,
		MigrationJobID:         7,
		MinWriteTSExclusive:    100,
		Armed:                  true,
	}}, states)
}

func TestInternalApplyTargetStagedReadinessRejectsArmedZeroMinWriteTS(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewMVCCStore()
	proposer := &applyingMigrationProposer{
		fsm: kv.NewKvFSMWithHLC(st, nil),
	}
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil,
		WithInternalStore(st),
		WithInternalMigrationProposer(proposer),
		WithInternalMigrationPromoteGate(func(context.Context) error { return nil }),
	)

	resp, err := internal.ApplyTargetStagedReadiness(ctx, &pb.TargetStagedReadinessRequest{
		JobId:                  9,
		RouteStart:             []byte("a"),
		RouteEnd:               []byte("z"),
		ExpectedCutoverVersion: 3,
		MigrationJobId:         7,
		Armed:                  true,
	})
	require.Nil(t, resp)
	require.Error(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.Equal(t, uint64(0), proposer.calls)
}

func TestInternalCleanupMigrationRejectsWhenOpcodeGateClosed(t *testing.T) {
	t.Parallel()

	proposer := &applyingMigrationProposer{fsm: kv.NewKvFSMWithHLC(store.NewMVCCStore(), nil)}
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil,
		WithInternalMigrationProposer(proposer),
		WithInternalMigrationCleanupGate(func(context.Context) error {
			return status.Error(codes.FailedPrecondition, "migration cleanup disabled for test")
		}),
	)

	resp, err := internal.CleanupMigration(context.Background(), &pb.CleanupMigrationRequest{
		JobId:     9,
		Mode:      pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		KeyFamily: distribution.MigrationFamilyUser,
	})
	require.Nil(t, resp)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Zero(t, proposer.calls)
}

func TestCleanupMigrationRejectsMixedHoldAndMetadataBeforeProposal(t *testing.T) {
	t.Parallel()
	st := store.NewMVCCStore()
	proposer := &applyingMigrationProposer{fsm: kv.NewKvFSMWithHLC(st, nil)}
	i := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(st),
		WithInternalMigrationProposer(proposer), WithInternalMigrationCleanupGate(func(context.Context) error { return nil }))
	activateInternalMigrationTestNamespace(t, i, proposer)
	request := &pb.CleanupMigrationRequest{JobId: 7, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_METADATA}
	legacyHold := []byte{0xb2, 1, 2, '{', '}'} // field 22, length-delimited
	before := proposer.calls
	for _, group := range []uint64{0, 9} {
		request.ExpectedSourceGroupId = group
		wire, err := proto.Marshal(request)
		require.NoError(t, err)
		var decoded pb.CleanupMigrationRequest
		require.NoError(t, proto.Unmarshal(append(wire, legacyHold...), &decoded))
		require.Equal(t, group, decoded.GetExpectedSourceGroupId())
		require.Equal(t, []byte("{}"), decoded.GetMvccHistoryHold())
		resp, err := i.CleanupMigration(t.Context(), &decoded)
		require.Nil(t, resp)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		require.Equal(t, before, proposer.calls)
	}
	wire, err := proto.Marshal(request)
	require.NoError(t, err)
	var decoded pb.CleanupMigrationRequest
	require.NoError(t, proto.Unmarshal(wire, &decoded))
	resp, err := i.CleanupMigration(t.Context(), &decoded)
	require.NoError(t, err)
	require.True(t, resp.GetDone())
	require.Equal(t, before+1, proposer.calls)
}

func TestCleanupMigrationRejectsNilBeforeProposal(t *testing.T) {
	i := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil)
	response, err := i.CleanupMigration(t.Context(), nil)
	require.Nil(t, response)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestPhysicalCleanupRPCRejectsBeforeHistoryHold(t *testing.T) {
	server, st, proposer, conf := activatedHistoryRPC(t)
	before := proposer.calls
	client := historyRPCClient(t, server)
	_, err := client.CleanupMigration(t.Context(), &pb.CleanupMigrationRequest{
		JobId: 7, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: []byte("n"), RangeEnd: []byte("p"), KeyFamily: distribution.MigrationFamilyUser,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: conf.Index,
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, store.ErrMigrationCleanupCutover.Error())
	require.Equal(t, before, proposer.calls)
	retainer, ok := st.(store.MVCCHistoryRetainer)
	require.True(t, ok)
	_, _, present, err := retainer.ReadMVCCHistoryHold(t.Context())
	require.NoError(t, err)
	require.False(t, present)
}

func TestCleanupMigrationRefusesLegacyAliasBeforeProposal(t *testing.T) {
	prefix := []byte(store.LegacyListMetaDeltaPrefix)
	for _, family := range []uint32{distribution.MigrationFamilyUser, distribution.MigrationFamilyLegacyListMetaDelta} {
		proposer := &applyingMigrationProposer{}
		internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalMigrationProposer(proposer))
		_, err := internal.CleanupMigration(t.Context(), &pb.CleanupMigrationRequest{
			JobId: 11, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS, KeyFamily: family,
			RangeStart: prefix, RangeEnd: store.PrefixScanEnd(prefix), RouteStart: []byte("m"), RouteEnd: []byte("z"),
			RequiresRouteKeyCheck: family == distribution.MigrationFamilyLegacyListMetaDelta,
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		require.Zero(t, proposer.calls)
	}
}

func TestInternalPromotionRefusesEmptyAcknowledgedLegacyBracket(t *testing.T) {
	st := store.NewMVCCStore()
	_, err := st.ImportVersions(t.Context(), store.ImportVersionsOptions{JobID: 7, BracketID: uint64(distribution.MigrationFamilyLegacyListMetaDelta), BatchSeq: 1})
	require.NoError(t, err)
	proposer := &applyingMigrationProposer{fsm: kv.NewKvFSMWithHLC(st, kv.NewHLC())}
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(st), WithInternalMigrationProposer(proposer), WithInternalMigrationPromoteGate(func(context.Context) error { return nil }))
	activateInternalMigrationTestNamespace(t, internal, proposer)
	before := proposer.calls
	_, err = internal.PromoteStagedVersions(t.Context(), &pb.PromoteStagedVersionsRequest{JobId: 7})
	require.ErrorContains(t, err, store.ErrLegacyAliasMigration.Error())
	require.Equal(t, before, proposer.calls)
}

func TestCleanupMigrationPrivateNonOwnerClearCannotAuthorizeProposal(t *testing.T) {
	ctx := t.Context()
	st := store.NewMVCCStore()
	proposer := &applyingMigrationProposer{fsm: kv.NewKvFSMWithHLC(st, nil)}
	internal := NewInternalWithEngine(nil, mockInternalLeader{}, nil, nil, WithInternalStore(st), WithInternalMigrationProposer(proposer))
	activateInternalMigrationTestNamespace(t, internal, proposer)
	ownership, ok := st.(store.MigrationOwnershipStore)
	require.True(t, ok)
	require.NoError(t, ownership.ClearMigrationStateWithOwnership(ctx, store.MigrationOwnershipState{
		Generation: "0123456789abcdef", JobID: 7, LocalGroupID: 2, OwnerGroupID: 1, Role: store.MigrationNonOwner,
		ConfigurationIndex: 9, CatalogVersion: 2, RouteID: 1, DescriptorHash: make([]byte, 32), WriteFloorKnown: true,
	}, proposer.index+1))
	before := proposer.calls
	prefix := distribution.MigrationStagedDataKeyPrefix(7)
	_, err := internal.CleanupMigration(ctx, &pb.CleanupMigrationRequest{JobId: 7, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: prefix, RangeEnd: store.PrefixScanEnd(prefix), KeyFamily: distribution.MigrationFamilyUser})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, store.ErrMigrationCleanupCutover.Error())
	require.Equal(t, before, proposer.calls)
}
