package kv

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestMigrationVersionAdoptionPreservesVersionTwoReplay(t *testing.T) {
	dir := t.TempDir()
	st, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	bindCASTestGroup(f)
	seedCASReaderPolicyForTest(t, f)
	f.SetApplyIndex(1)
	require.Nil(t, f.Apply([]byte(raftengine.RetirementMigrationVersionIdentityFrame)))
	version, err := migrationVersionIdentityVersion(t.Context(), st)
	require.NoError(t, err)
	require.Equal(t, migrationIdentityRetirementVersion, version)
	metadata, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	policy, err := readAppliedBootstrapPolicy(t.Context(), metadata, f.raftBootstrapIdentity, 1)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.PolicyRetirementVersion, policy.Version)
	require.NoError(t, f.VersionRetirementReady())
	installSourceOwnershipForTest(t, f, 0)
	require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("old"), 10, 0))
	requireCASProgress(t, f, 11)
	snap, err := f.CaptureOwnerSnapshotAt(11)
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = snap.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, snap.Close())

	received, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, received.Close()) })
	learner := newKVFSMWithHLC(received, NewHLC(), WithRouteHistory(nil, 1))
	bindCASTestGroup(learner)
	require.NoError(t, learner.RestoreWithRaftSnapshotCommitAt(&image, 11, nil))

	require.NoError(t, st.Close())
	st, err = store.NewPebbleStore(dir)
	require.NoError(t, err)
	f = newKVFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1))
	bindCASTestGroup(f)
	// b2ed7fdd splitMigrationCleanupRequest for the user bracket [m,z),
	// bound to configuration 9 and source group 1 (field 22, varint).
	frame, err := hex.DecodeString("0d080b10011a016d22017a30143880084080808002488080800850015a016d62017a68017801880109900101b00101")
	require.NoError(t, err)
	req := &pb.CleanupMigrationRequest{}
	require.NoError(t, proto.Unmarshal(frame[1:], req))
	replay := func(replica *kvFSM) store.CleanupVersionsResult {
		requireCASProgress(t, replica, 11)
		require.ErrorIs(t, CheckMigrationCleanupAuthority(t.Context(), replica.store, replica.shardGroupID, req), store.ErrMigrationCleanupCutover)
		replica.SetApplyIndex(12)
		response := replica.Apply(frame)
		result, ok := response.(store.CleanupVersionsResult)
		require.Truef(t, ok, "cleanup returned %T: %v", response, haltApplyOf(response))
		requireCASProgress(t, replica, 12)
		require.True(t, result.Done)
		require.Empty(t, result.NextCursor)
		require.EqualValues(t, 1, result.DeletedRows)
		require.EqualValues(t, 28, result.DeletedBytes)
		require.EqualValues(t, 37, result.ScannedBytes)
		replica.SetApplyIndex(12)
		require.Nil(t, replica.Apply(frame))
		requireCASProgress(t, replica, 12)
		_, err := replica.store.GetAt(t.Context(), []byte("n"), 30)
		require.ErrorIs(t, err, store.ErrKeyNotFound)
		return result
	}
	expected := replay(f)
	require.Equal(t, "job/11/family/1/config/9/3e8aab51775d523313319f99f43bed7648ac7c2255d274e9d12c2b36b97e82f2", expected.RetirementID)
	require.Equal(t, expected, replay(learner))
	f.SetApplyIndex(13)
	require.Nil(t, f.Apply(EncodeMigrationVersionIdentityActivation()))
	active, err := MigrationVersionAdoptionEnabled(t.Context(), st)
	require.NoError(t, err)
	require.True(t, active)
	require.NoError(t, f.VersionRetirementReady())
	f.SetApplyIndex(14)
	require.Equal(t, store.CleanupVersionsResult{Done: true, RetirementID: expected.RetirementID}, f.Apply(frame))
	requireCASProgress(t, f, 14)
	_, err = st.GetAt(t.Context(), []byte("n"), 30)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

// These are complete b2ed7fdd Raft commands, including the dispatcher byte.
const (
	v2DirectGroupFrame = "0d080b10011a016d22017a30145001880109900101b00101"
	v2TailFrame        = "0d080b10011a016d30143880084080808002488080800850015a016d68017801880109900101b00101"
)

// Index-11 FSM snapshots emitted by b2ed7fdd (gzip/base64). Each contains
// n=old@10, the v2 marker, configuration 9 and an unretired job 11.
// The cutover fixture seeds a terminal receipt independently of retirement.
const (
	v2OwnerSnapshot = "H4sIAAAAAAAA/6VUQW/TMBROWwltY7vCxA1fdslEUgajkXbYsrJ13bSyVkUCTZObvAZrnh05zlbEekFcpl2QOCK0CxI/gDMS" +
		"R878Ei5wxkmdrg2dhrQnWX7+/Pze588vqdbbrc1t1za0VevtnbbrlqeU//7t8p0ZY9yKei5M9P6NWtNu4eUbtAEMBJaEM+Qg" +
		"yy4/XHr0ePlJBXc8H7r5NTLRFu/U1pFj2yba5h6mG4LHYYqYaPdE5RoFXCwx5UEbRJQWKCuIsy4J4kHJGvOhh5yKiVbDkBLw" +
		"NZBk3yHsuSASWs1qz6NxRI5BJVAbezyW0JRYSMW482xlBWmsynyFQKARCikHFRmA2uhiGoGOTOgpLg0sgMkhYploHSJPkFBy" +
		"sYmjVyrbalBz/3OkVcEDdTxCjpJ2Nxwqe0Mtcne4Gcv+volSZZ9SzkWd8RPFRopYJW7yWHjQEtg7BDFkamcbeWL9/aWsp3KN" +
		"hFJxJUmWSgwWUzoqTrLu38715T09Nx5c9uyYFX5dfg9rDcuy9eHvV8UXJ+NjMSPDuG7Og8aEoBnGfbCdimVZpevLD+xz6e6P" +
		"L78LpW+f/vyc/nhxsffibG5+7uuHWXR+Pn9r9l2mzBEJBgovHg/eZpH4qoGJfJ0xKC5o577ssdMjkPh0eOjAG223A5K84lU3" +
		"MqbGl9NZAMuc/D/IyG7Lqf8XH4ZDqsAEAAA="
	v2TailSnapshot = "H4sIAAAAAAAA/6VUz2/TMBROWwltYzszccOXXTKRlPGjkSYxsm4r3bSyVkUCTZObvAYLz44cZytivXFBO3JEaJdJ/AGckThy" +
		"5n/gzgXOOKmTtaHTkPYky+99fn7+/Pkl9Wa3s7Xt2oa2erO703Xd6ozyzZ/V8zlj0sp6Lk31/s16rN3Sy7doExgILAlnyEGW" +
		"Xb23cv/Bw0c13PN86BdjZKKnvNdYR45tm2ibe5huCh6HKWKi3WNVaxxwscSUB10QUXpAVUGc9UkQj45sMB8GyKmZaC0MKQFf" +
		"A0n1HcKeCyKh064PPBpH5AhUAbWwx2MJbYmFVIx7z1ZXkcbqzEcOiylNYgopA5UXgIL7mEag8xJyikkLC2AyRywTrUPkCRJK" +
		"LrZw9EpVXwsa7n+OlAV4oLZHyFHC7oa5rtdUonCH67Ec7pso1XWDci6ajB8rNlLEqnCbx8KDjsDeaxA5UztbKBIb7q9kHVVo" +
		"I5SKK0kSRvmT5OIk8fBmoStv67l196JjJ6z06+JreNKyLFtv/nZZfnk6PpEzNoyr5iJoTEmaY9wH26lZllW5+viRnVduff/8" +
		"u1T5+unPj9mPZ2d7L94vLC58+TCPTk8Xb8y/y5Q5JMFI4eWj0dssE181MJFvMgblJe3ckQN2cggSn+SbDrzxdjsgyStediNj" +
		"ZjKczRJY5hT/QEZ2W079vzndNwi+BAAA"
	v2CutoverSnapshot = "H4sIAAAAAAAA/6VUzW/TMBRPWwltYzszccMXLplIyvhopR1KVrbSTStrVSTQNLnJa2bh2ZHjbEWsNy5oRy5ICO2CxB/AGYkj" +
		"Z/4SLuOMkzpZEzoNaU+y/N7P78s/v6TZ7vc2txzb0NJs97f7jlOdU/rH80FtwchLWe+lmdq/Xg2tll69RRvAQGBJOEN1ZNnV" +
		"+6sPHj56XMMD14Nh0UYmesYHrXVUt20TbXEX0w3BoyBBTLRzrHJlQNVEDpaYcr8PIkwKxBBnQ+JHk5It5sEI1WsmagQBJeBp" +
		"IM6+TdgLQST0us2RS6OQHIFKoA52eSShK7GQquPB87U1pLEm8xQCvkYoJAWVpw/qYIhpCNpTt9fBApjMEMtE6xC6ggSSi00c" +
		"HqhsDb/l/OdKqoILKjxEdUXtTpAxe00uCne4XpfjPRMlzD6lnIs248eqGykilbjLI+FCT2D3NYisUys9yDdmjfdW05EqzBFK" +
		"uJUkNhUXLKJ0mpvYHt8sjOVtvXfuXYxsTkq/Lz6HJx3LsnXwj8v8y7PxnM/UMq7ai6Axw2mBcQ/ses2yrMrV5SfypXLr59fz" +
		"UuX75z+/5j+dne2+fL+0vPTtwyI6PV2+sfguZeaQ+BOGV44mT7NCPDW/RL5JOyjf1codOWInhyDxSRa0705P2z6JH/GyGxlz" +
		"eXM+dWCpUvwFGeltOfX+Ar3rBN+/BAAA"
)

func TestHistoricalV2CleanupWireVerdicts(t *testing.T) {
	for _, tc := range []struct {
		name, wire, snapshot string
	}{
		{"direct source group", v2DirectGroupFrame, v2OwnerSnapshot},
		{"final runner bracket", v2TailFrame, v2TailSnapshot},
		{"direct cutover", v2DirectGroupFrame, v2CutoverSnapshot},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame, err := hex.DecodeString(tc.wire)
			require.NoError(t, err)
			req := &pb.CleanupMigrationRequest{}
			require.NoError(t, proto.Unmarshal(frame[1:], req))
			for _, replica := range historicalV2Replicas(t, tc.snapshot) {
				require.ErrorIs(t, CheckMigrationCleanupAuthority(t.Context(), replica.store, 1, req), store.ErrMigrationCleanupCutover)
				replica.SetApplyIndex(12)
				resp := replica.Apply(frame)
				want := store.CleanupVersionsResult{Done: true, DeletedRows: 1, DeletedBytes: 28, ScannedBytes: 37,
					RetirementID: "job/11/family/1/config/9/3e8aab51775d523313319f99f43bed7648ac7c2255d274e9d12c2b36b97e82f2"}
				// Historical scan accounting includes the encoded MVCC key on Pebble.
				if _, disk := replica.store.(raftengine.AppliedIndexReader); disk {
					requireCASProgress(t, replica, 12)
				} else {
					want.ScannedBytes = 28
				}
				require.Equal(t, want, resp)
				replica.SetApplyIndex(12)
				require.Nil(t, replica.Apply(frame))
				_, err = replica.store.GetAt(t.Context(), []byte("n"), 30)
				require.ErrorIs(t, err, store.ErrKeyNotFound)
			}
		})
	}
}

func historicalV2Replicas(t *testing.T, snapshot string) []*kvFSM {
	t.Helper()
	disk, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	var replicas []*kvFSM
	for _, st := range []store.MVCCStore{store.NewMVCCStore(), disk} {
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		f := newKVFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1))
		bindCASTestGroup(f)
		image, err := gzip.NewReader(base64.NewDecoder(base64.StdEncoding, strings.NewReader(snapshot)))
		require.NoError(t, err)
		require.NoError(t, f.RestoreWithRaftSnapshotCommitAt(image, 11, nil))
		require.NoError(t, image.Close())
		if st == disk {
			requireCASProgress(t, f, 11)
		}
		replicas = append(replicas, f)
	}
	return replicas
}

func TestVersionTwoReplayQuarantinesUnsafeSelectors(t *testing.T) {
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f := newKVFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1))
	bindCASTestGroup(f)
	seedCASReaderPolicyForTest(t, f)
	f.SetApplyIndex(1)
	require.Nil(t, f.Apply([]byte(raftengine.RetirementMigrationVersionIdentityFrame)))
	installSourceOwnershipForTest(t, f, 0)
	require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("old"), 10, 0))
	req := &pb.CleanupMigrationRequest{
		KeyFamily: distribution.MigrationFamilyUser, JobId: 11, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: []byte("n"), RangeEnd: []byte("o"), MaxCommitTs: 20,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: 9,
	}
	modern, err := MarshalMigrationCleanupCommand(req)
	require.NoError(t, err)
	f.SetApplyIndex(12)
	require.ErrorIs(t, haltApplyOf(f.Apply(modern)), store.ErrMigrationCleanupCutover)
	for _, change := range []func(*pb.CleanupMigrationRequest){
		func(r *pb.CleanupMigrationRequest) { r.KeyFamily = 0 },
		func(r *pb.CleanupMigrationRequest) { r.KeyFamily = distribution.MigrationFamilyLegacyListMetaDelta },
		func(r *pb.CleanupMigrationRequest) { r.MvccHistoryHold = []byte{1} },
		func(r *pb.CleanupMigrationRequest) { r.ProtoReflect().SetUnknown([]byte{0xc0, 1, 1}) },
		func(r *pb.CleanupMigrationRequest) {
			r.RangeStart, r.RangeEnd = []byte("m"), []byte("z")
			r.RouteStart, r.RouteEnd = r.RangeStart, r.RangeEnd
			r.RequiresRouteKeyCheck, r.ExcludeKnownInternal = true, true
			r.ProtoReflect().SetUnknown([]byte{0xb0, 1, 2})
		},
		func(r *pb.CleanupMigrationRequest) { r.ProtoReflect().SetUnknown([]byte{0xb0, 1, 2}) },
		func(r *pb.CleanupMigrationRequest) {
			r.RangeStart = []byte(store.LegacyListMetaDeltaPrefix)
			r.RangeEnd = store.PrefixScanEnd(r.RangeStart)
		},
	} {
		other := proto.CloneOf(req)
		change(other)
		frame := historicalCleanupFrame(t, other)
		f.SetApplyIndex(12)
		require.Error(t, haltApplyOf(f.Apply(frame)))
		value, err := st.GetAt(t.Context(), []byte("n"), 30)
		require.NoError(t, err)
		require.Equal(t, []byte("old"), value)
	}
	frame := historicalCleanupFrame(t, req)
	f.SetApplyIndex(12)
	require.IsType(t, store.CleanupVersionsResult{}, f.Apply(frame))
	f.SetApplyIndex(12)
	require.Nil(t, f.Apply(frame), "the successful entry advanced durable replay progress")
}

// A caller can implement Value and return the decoded protobuf even for an
// unexported key. Possessing the request alone cannot grant replay authority.
type cleanupRequestContext struct {
	context.Context
	request *pb.CleanupMigrationRequest
}

func (c cleanupRequestContext) Value(key any) any {
	if value := c.Context.Value(key); value != nil {
		return value
	}
	return c.request
}

func TestHistoricalV2CutoverRequiresOrderedApply(t *testing.T) {
	frame, err := hex.DecodeString(v2DirectGroupFrame)
	require.NoError(t, err)
	req := &pb.CleanupMigrationRequest{}
	require.NoError(t, proto.Unmarshal(frame[1:], req))
	for _, f := range historicalV2Replicas(t, v2CutoverSnapshot) {
		retirement, record, err := f.prepareMigrationVersionRetirement(t.Context(), req)
		require.NoError(t, err)
		require.NotNil(t, record)
		applier, ok := f.store.(store.RaftEntryApplier)
		require.True(t, ok)
		require.Equal(t, migrationRetirementSelectorVersion, record.Selector[0])
		historical := *record
		historical.Selector, err = encodeRetirementSelector(req, historicalRetirementSelectorVersion)
		require.NoError(t, err)
		for _, candidate := range []*store.VersionRetirement{record, &historical} {
			opts := migrationCleanupOptionsFromProto(req, 12)
			opts.Retirement = candidate
			for _, stage := range []func(context.Context) error{
				func(ctx context.Context) error { return retirement.StageVersionRetirement(ctx, *candidate) },
				func(ctx context.Context) error { _, err := store.StageRaftEntryMigrationCleanup(ctx, opts); return err },
			} {
				err := applier.ApplyRaftEntry(t.Context(), 12, func(ctx context.Context) error {
					return stage(cleanupRequestContext{Context: ctx, request: req})
				})
				require.ErrorIs(t, err, store.ErrMigrationCleanupCutover)
			}
		}
		aboveFence := proto.CloneOf(req)
		aboveFence.MaxCommitTs = 22 // The receipt fences writes through 21.
		wire, err := MarshalMigrationCleanupCommand(aboveFence)
		require.NoError(t, err)
		f.SetApplyIndex(12)
		require.ErrorIs(t, haltApplyOf(f.Apply(wire)), store.ErrMigrationCleanupCutover)
		value, err := f.store.GetAt(t.Context(), []byte("n"), 30)
		require.NoError(t, err)
		require.Equal(t, []byte("old"), value)
	}
}

func TestHistoricalV2FinalBracketBoundaries(t *testing.T) {
	frame, err := hex.DecodeString(v2TailFrame)
	require.NoError(t, err)
	req := &pb.CleanupMigrationRequest{}
	require.NoError(t, proto.Unmarshal(frame[1:], req))
	_, err = decodeHistoricalCleanup(frame[1:])
	require.NoError(t, err)
	for _, start := range [][]byte{[]byte(store.LegacyListMetaDeltaPrefix), distribution.MigrationStagedDataScanPrefix()} {
		overlap := proto.CloneOf(req)
		overlap.RangeStart, overlap.RouteStart = start, start
		data, err := proto.Marshal(overlap)
		require.NoError(t, err)
		_, err = decodeHistoricalCleanup(data)
		require.ErrorIs(t, err, store.ErrMigrationCleanupCutover)
	}
	for _, f := range historicalV2Replicas(t, v2OwnerSnapshot) {
		f.SetApplyIndex(12)
		requireCASRejection(t, f.Apply(frame), store.ErrMigrationOwnership)
		value, err := f.store.GetAt(t.Context(), []byte("n"), 30)
		require.NoError(t, err)
		require.Equal(t, []byte("old"), value)
	}
}

func TestVersionTwoReplayAfterClearRejectsRetiredJob(t *testing.T) {
	f, st, req := prepareRetiredVersionTwoCleanup(t)
	req.Ownership, req.RouteStart, req.RouteEnd = nil, nil, nil
	frame := historicalCleanupFrame(t, req)
	f.SetApplyIndex(14)
	requireCASRejection(t, f.Apply(frame), store.ErrMigrationRetired)
	requireCASProgress(t, f, 14)
	value, err := st.GetAt(t.Context(), []byte("n"), 30)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), value)
}

func TestMigrationVersionAdoptionRejectsRetiredCleanupBeforeProposal(t *testing.T) {
	f, st, req := prepareRetiredVersionTwoCleanup(t)
	f.SetApplyIndex(14)
	require.Nil(t, f.Apply(EncodeMigrationVersionIdentityActivation()))
	requireCASProgress(t, f, 14)
	ctx := t.Context()
	before, err := readMigrationServingState(ctx, st)
	require.NoError(t, err)

	require.ErrorIs(t, CheckMigrationCleanupAuthority(ctx, st, f.shardGroupID, req), store.ErrMigrationRetired)
	requireCASProgress(t, f, 14)
	after, err := readMigrationServingState(ctx, st)
	require.NoError(t, err)
	require.Equal(t, before, after)
	value, err := st.GetAt(ctx, []byte("n"), 30)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), value)
}

func prepareRetiredVersionTwoCleanup(t *testing.T) (*kvFSM, store.MVCCStore, *pb.CleanupMigrationRequest) {
	t.Helper()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	bindCASTestGroup(f)
	seedCASReaderPolicyForTest(t, f)
	f.SetApplyIndex(1)
	require.Nil(t, f.Apply([]byte(raftengine.RetirementMigrationVersionIdentityFrame)))
	version, err := migrationVersionIdentityVersion(t.Context(), st)
	require.NoError(t, err)
	require.Equal(t, migrationIdentityRetirementVersion, version)
	metadata, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	policy, err := readAppliedBootstrapPolicy(t.Context(), metadata, f.raftBootstrapIdentity, 1)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.PolicyRetirementVersion, policy.Version)
	require.NoError(t, f.VersionRetirementReady())
	installSourceOwnershipForTest(t, f, 0)
	require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("old"), 10, 0))
	cutover := installCleanupCutoverForTest(t, f)
	return f, st, &pb.CleanupMigrationRequest{
		KeyFamily: distribution.MigrationFamilyUser, JobId: 11, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: []byte("n"), RangeEnd: []byte("o"), MaxCommitTs: 20,
		RouteStart: []byte("m"), RouteEnd: []byte("z"), Ownership: cutover,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: 9,
	}
}

func TestRouteScopedActivationFencedAfterHistoricalReplay(t *testing.T) {
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	bindCASTestGroup(f)
	seedCASReaderPolicyForTest(t, f)
	for i, frame := range []string{"\x06MVI\x01", "\x06MVI\x02", "\x06MVI\x03"} {
		f.SetApplyIndex(uint64(i + 1))
		require.Nil(t, f.Apply([]byte(frame)))
		version, err := migrationVersionIdentityVersion(t.Context(), st)
		require.NoError(t, err)
		require.EqualValues(t, i+1, version)
		active, err := MigrationVersionAdoptionEnabled(t.Context(), st)
		require.NoError(t, err)
		require.Equal(t, i == 2, active)
	}
	f.SetApplyIndex(4)
	candidate, err := MarshalRouteScopedMigrationActivation(RouteScopedMigrationActivation{
		Group: f.shardGroupID, Lineage: [16]byte{1}, Attempt: [32]byte{1}, LogicalActivationIndex: 1,
		Configuration: raftengine.NativeConfiguration{Index: 1, Voters: []uint64{1}, Members: []raftengine.NativeConfigurationMember{{ID: 1, Address: "a"}}},
		Manifest:      RouteScopedMigrationManifest(), Authorization: []byte("[]"),
	})
	require.NoError(t, err)
	for _, frame := range []string{string(candidate), raftengine.RouteScopedMigrationFrame, raftengine.RouteScopedMigrationFrame + "{}", "\x06MVI\x05", "\x06MVI\x03junk"} {
		require.IsType(t, (*haltApplyResponse)(nil), f.Apply([]byte(frame)))
		requireCASProgress(t, f, 3)
		version, err := migrationVersionIdentityVersion(t.Context(), st)
		require.NoError(t, err)
		require.EqualValues(t, 3, version)
		policy, err := LoadAppliedBootstrapPolicy(t.Context(), st, f.raftBootstrapIdentity, 3)
		require.NoError(t, err)
		require.Equal(t, raftbootstrap.PolicyAdoptionVersion, policy.Version)
	}
}

func TestMigrationMarkerRejectsUnsupportedGenerations(t *testing.T) {
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	metadata, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	for _, value := range [][]byte{{}, {0}, {4}, {5}, {3, 0}} {
		require.NoError(t, metadata.ApplyRaftControlMetadata(t.Context(), func(ctx context.Context) error {
			return metadata.StageRaftControlMetadata(ctx, migrationVersionIdentityKey, value)
		}))
		for _, check := range []func(context.Context, store.MVCCStore) (bool, error){MigrationVersionIdentityEnabled, MigrationVersionRetirementEnabled, MigrationVersionAdoptionEnabled} {
			active, err := check(t.Context(), st)
			require.Error(t, err)
			require.False(t, active)
		}
	}
}

func TestRouteScopedActivationDurableReadiness(t *testing.T) {
	for _, tc := range []struct{ name, rejection string }{
		{"reserved", errMigrationRetirementActivationBusy.Error()},
		{"stale address", raftbootstrap.ErrInconsistent.Error()},
		{"wrong logical activation", ErrMVCCActivationUnauthorized.Error()},
		{"missing inventory", store.ErrMigrationDrainEvidenceUnavailable.Error()},
		{"ready inventory", "route-scoped migration activation unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, err := store.NewPebbleStore(t.TempDir())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			f := newGuardedApplyFSM(t, st)
			policy := guardedNewPolicy()
			policy.Version = raftbootstrap.PolicyAdoptionVersion
			if tc.name == "reserved" {
				cmd := guardedReserveCommand(t, policy, 10)
				policy, err = raftbootstrap.ParsePolicyRecord(cmd.Inner)
				require.NoError(t, err)
			}
			seedGuardedNewPolicy(t, st, policy, 10)
			applier, ok := st.(store.RaftEntryApplier)
			require.True(t, ok)
			activationStore, ok := st.(store.MVCCActivationStore)
			require.True(t, ok)
			control, ok := st.(store.RaftControlMetadataStore)
			require.True(t, ok)
			logical := store.MVCCActivation{Group: policy.Identity.Group, Lineage: policy.Identity.Cluster,
				Index: 11, Term: 1, ConfigurationIndex: 5, EntryDigest: [32]byte{1}}
			require.NoError(t, applier.ApplyRaftEntry(t.Context(), 11, func(ctx context.Context) error {
				if err := activationStore.StageMVCCActivation(ctx, logical); err != nil {
					return err
				}
				return control.StageRaftControlMetadata(ctx, migrationVersionIdentityKey, []byte{3})
			}))
			applied := logical.Index
			if tc.name == "ready inventory" {
				applied++
				inventory, ok := st.(store.MigrationDrainInventoryStore)
				require.True(t, ok)
				require.NoError(t, applier.ApplyRaftEntry(t.Context(), applied, func(ctx context.Context) error {
					return inventory.StageMigrationDrainInventory(ctx, store.MigrationDrainInventory{
						Group: logical.Group, Lineage: logical.Lineage, Index: applied, CatalogIndex: 1,
						FenceDigest: [32]byte{1}, Jobs: []store.MigrationDrainJob{},
					})
				}))
			}
			conf := raftengine.NativeConfiguration{Index: 5, Voters: []uint64{1}, Members: []raftengine.NativeConfigurationMember{{ID: 1, Address: "node1:9000"}}}
			if tc.name == "stale address" {
				conf.Members[0].Address = "old:9000"
			}
			logicalIndex := logical.Index
			if tc.name == "wrong logical activation" {
				logicalIndex--
			}
			frame, err := MarshalRouteScopedMigrationActivation(RouteScopedMigrationActivation{
				Group: logical.Group, Lineage: logical.Lineage, LogicalActivationIndex: logicalIndex, Configuration: conf,
				Manifest: RouteScopedMigrationManifest(), Attempt: [32]byte{1}, Authorization: []byte{1},
			})
			require.NoError(t, err)
			before, err := LoadAppliedBootstrapPolicy(t.Context(), st, policy.Identity, applied)
			require.NoError(t, err)
			f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(applied+1, 1, 0, frame))
			f.SetApplyNativeConfiguration(conf)
			result := f.Apply(frame)
			halt, ok := result.(*haltApplyResponse)
			require.True(t, ok)
			require.ErrorContains(t, halt.HaltApply(), tc.rejection)
			requireCASProgress(t, f, applied)
			version, err := migrationVersionIdentityVersion(t.Context(), st)
			require.NoError(t, err)
			require.EqualValues(t, 3, version)
			got, err := LoadAppliedBootstrapPolicy(t.Context(), st, policy.Identity, applied)
			require.NoError(t, err)
			require.Equal(t, before, got)
		})
	}
}
