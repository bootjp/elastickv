package adapter

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const v4AliasBracket = uint64(distribution.MigrationFamilyLegacyListMetaDelta)

func TestMigrationV4PublicFamilyValues(t *testing.T) {
	for _, tc := range []struct {
		key    string
		family uint32
	}{
		{"!lst|delta|plain", distribution.MigrationFamilyListMetaDelta},
		{"!ddb|seal|plain", distribution.MigrationFamilyDynamoSnapshotSeal},
	} {
		t.Run(tc.key, func(t *testing.T) {
			key := []byte(tc.key)
			require.NoError(t, validatePublicMutationKey(key))
			require.Equal(t, key, kv.RouteOwnershipKey(key))
			st := store.NewMVCCStore()
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			require.NoError(t, st.PutAt(t.Context(), key, []byte("public"), 20, 0))
			p := v4OpenRangeFixture(t, key, store.PrefixScanEnd(key))
			user, _, _ := exportManifestFixture(t, st, p, distribution.MigrationFamilyUser, 4)
			require.Empty(t, user.OrderedEvents.Events)
			page, _, seal := exportManifestFixture(t, st, p, tc.family, 4)
			require.True(t, page.Terminal)
			require.EqualValues(t, 1, seal.EventCount)
			require.Len(t, page.OrderedEvents.Events, 1)
			require.Equal(t, key, page.OrderedEvents.Events[0].RawKey)
			require.Equal(t, []byte("public"), page.OrderedEvents.Events[0].Payload)
		})
	}
}

func TestMigrationV4PublicChunkBlobBlocksEveryBracket(t *testing.T) {
	for _, key := range [][]byte{[]byte("!s3|chunkblob|plain"), s3keys.ChunkBlobKey([32]byte{1})} {
		require.NoError(t, validatePublicMutationKey(key))
		require.Equal(t, key, kv.RouteOwnershipKey(key))
		st := store.NewMVCCStore()
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		require.NoError(t, st.PutAt(t.Context(), key, []byte("public"), 20, 0))
		p := v4OpenRangeFixture(t, key, store.PrefixScanEnd(key))
		for _, checkpoint := range p.Job.BracketProgress {
			d, err := deriveMigrationV4Descriptor(p, checkpoint.BracketID)
			require.ErrorIs(t, err, errV4Authority)
			require.Nil(t, d)
		}
	}
}

func v4OpenFixture(t *testing.T) *migrationV4OpenProof {
	t.Helper()
	return v4OpenRangeFixture(t, []byte("d"), []byte("m"))
}

func v4OpenRangeFixture(t *testing.T, start, end []byte) *migrationV4OpenProof {
	t.Helper()
	r := distribution.RouteDescriptor{RouteID: 3, ParentRouteID: 1, GroupID: 7, State: distribution.RouteStateWriteFenced, Start: start, End: end}
	hash, err := distribution.OwnershipPartitionDescriptorHash(r)
	require.NoError(t, err)
	manifest, err := distribution.PlanMigrationV4Manifest(start, end)
	require.NoError(t, err)
	var plan []distribution.MigrationBracket
	for _, entry := range manifest.Entries() {
		plan = append(plan, entry.MigrationBracket)
	}
	j := distribution.SplitJob{JobID: 5, SourceGroupID: 7, TargetGroupID: 8, SourceRouteID: 1, WorkingSourceRouteID: 3, SplitKey: r.Start,
		Phase: distribution.SplitJobPhaseDeltaCopy, FenceTS: 30, FenceCatalogVersion: 6, PostFenceDrainCompleted: true,
		BracketProgress: distribution.SplitJobBracketProgressForPlan(plan, distribution.SplitJobExportPhaseDeltaCopy)}
	o := store.MigrationOwnershipState{JobID: 5, Generation: "0123456789abcdef", LocalGroupID: 7, OwnerGroupID: 7, Role: store.MigrationOwner,
		RouteID: 3, ParentRouteID: 1, RouteStart: r.Start, RouteEnd: r.End, DescriptorHash: hash, ConfigurationIndex: 4, AppliedIndex: 9, CatalogVersion: 6}
	o.WriteFloorKnown = true
	o.SourceTrackerVersion = 2
	o.SourceAppliedIndex = 9
	o.Receipts = []store.MigrationOwnershipReceipt{{Operation: store.MigrationOwnershipAcquire, CatalogVersion: 6, ConfigurationIndex: 4, AppliedIndex: 9, DescriptorHash: hash}}
	hold := func(group uint64, tag byte, start, end []byte) store.MVCCHistoryHold {
		return store.MVCCHistoryHold{Source: store.MigrationCaptureIdentity{SourceGroupID: group, JobID: 5, Generation: 1, Lineage: [32]byte{tag}},
			ConfigurationIndex: 4, PrepareIndex: 12, Floor: 10, Start: start, End: end}
	}
	staged := distribution.MigrationStagedDataKeyPrefix(j.JobID)
	src := hold(j.SourceGroupID, 1, r.Start, r.End)
	dst := hold(j.TargetGroupID, 2, staged, store.PrefixScanEnd(staged))
	return &migrationV4OpenProof{Job: j, Route: r, Owner: o, SourceHold: src, TargetHold: dst, Binding: &migrationV4FenceBinding{
		ManifestDigest: manifest.Digest(), DrainedBracketID: uint64(distribution.MigrationFamilyTxnLock),
		JobID: 5, CatalogVersion: 6, Cut: 30, Generation: o.Generation, RouteHash: hash, SourceHoldID: migrationV4HoldID(src), TargetHoldID: migrationV4HoldID(dst)}}
}

func TestMigrationV4AuthorityHeader(t *testing.T) {
	p := v4OpenFixture(t)
	d, err := deriveMigrationV4Descriptor(p, v4AliasBracket)
	require.NoError(t, err)
	h := d.header
	got, err := validateMigrationV4Header(p, v4AliasBracket, proto.CloneOf(h))
	require.NoError(t, err)
	require.True(t, got.noReclaim)
	require.Equal(t, distribution.MigrationStagedDataKeyPrefix(5), got.privatePrefix)
	fields := h.ProtoReflect().Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		field := fields.Get(i)
		t.Run(string(field.Name()), func(t *testing.T) {
			m := proto.CloneOf(h)
			switch field.Kind() {
			case protoreflect.Uint64Kind:
				m.ProtoReflect().Set(field, protoreflect.ValueOfUint64(m.ProtoReflect().Get(field).Uint()+1))
			case protoreflect.BytesKind:
				m.ProtoReflect().Set(field, protoreflect.ValueOfBytes([]byte("wrong")))
			case protoreflect.StringKind:
				m.ProtoReflect().Set(field, protoreflect.ValueOfString("wrong"))
			case protoreflect.BoolKind, protoreflect.EnumKind, protoreflect.Int32Kind, protoreflect.Sint32Kind,
				protoreflect.Uint32Kind, protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed32Kind,
				protoreflect.Fixed32Kind, protoreflect.FloatKind, protoreflect.Sfixed64Kind, protoreflect.Fixed64Kind,
				protoreflect.DoubleKind, protoreflect.MessageKind, protoreflect.GroupKind:
				t.Fatalf("add mutation for %v", field)
			}
			_, err := validateMigrationV4Header(p, v4AliasBracket, m)
			require.Error(t, err)
		})
	}
	for name, mutate := range map[string]func(*pb.MigrationV4JobHeader){
		"all raw keys":           func(m *pb.MigrationV4JobHeader) { m.PhysicalStart = nil; m.PhysicalEnd = nil },
		"user over alias bounds": func(m *pb.MigrationV4JobHeader) { m.BracketId = uint64(distribution.MigrationFamilyUser) },
		"unknown field":          func(m *pb.MigrationV4JobHeader) { m.ProtoReflect().SetUnknown([]byte{8, 1}) },
	} {
		t.Run(name, func(t *testing.T) {
			m := proto.CloneOf(h)
			mutate(m)
			_, err := validateMigrationV4Header(p, m.BracketId, m)
			require.Error(t, err)
		})
	}
	for _, id := range []uint64{0, 999, uint64(distribution.MigrationFamilyTxnLock), uint64(distribution.MigrationFamilySQSPartitionedMessageData)} {
		_, err := validateMigrationV4Header(p, id, h)
		require.Error(t, err)
	}
	_, err = validateMigrationV4Header(nil, v4AliasBracket, h)
	require.Error(t, err)
	_, err = validateMigrationV4Header(p, v4AliasBracket, nil)
	require.Error(t, err)
}

func TestMigrationV4AuthorityRejectsUnboundProof(t *testing.T) {
	for name, mutate := range map[string]func(*migrationV4OpenProof){
		"v3 job only":               func(p *migrationV4OpenProof) { p.Binding = nil },
		"cut":                       func(p *migrationV4OpenProof) { p.Binding.Cut++ },
		"undrained":                 func(p *migrationV4OpenProof) { p.Job.PostFenceDrainCompleted = false },
		"missing ownership receipt": func(p *migrationV4OpenProof) { p.Owner.Receipts = nil },
		"owner job":                 func(p *migrationV4OpenProof) { p.Owner.JobID++ },
		"owner generation":          func(p *migrationV4OpenProof) { p.Owner.Generation += "2" },
		"nonowner":                  func(p *migrationV4OpenProof) { p.Owner.Role = store.MigrationNonOwner },
		"substituted route":         func(p *migrationV4OpenProof) { p.Owner.RouteEnd = nil },
		"absent route":              func(p *migrationV4OpenProof) { p.Route = distribution.RouteDescriptor{} },
		"route no longer fenced":    func(p *migrationV4OpenProof) { p.Route.State = distribution.RouteStateActive },
		"stale configuration":       func(p *migrationV4OpenProof) { p.TargetHold.ConfigurationIndex++ },
		"wrong lineage":             func(p *migrationV4OpenProof) { p.SourceHold.Source.Lineage[0]++ },
		"missing target hold":       func(p *migrationV4OpenProof) { p.TargetHold = store.MVCCHistoryHold{} },
		"unconfirmed":               func(p *migrationV4OpenProof) { p.SourceHold.Floor = 0 },
		"other job hold":            func(p *migrationV4OpenProof) { p.TargetHold.Source.JobID++ },
		"unknown family":            func(p *migrationV4OpenProof) { p.Job.BracketProgress[0].Family = 999 },
		"missing bracket":           func(p *migrationV4OpenProof) { p.Job.BracketProgress = p.Job.BracketProgress[1:] },
		"foreign manifest":          func(p *migrationV4OpenProof) { p.Binding.ManifestDigest[0]++ },
		"missing lock drain":        func(p *migrationV4OpenProof) { p.Binding.DrainedBracketID = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			p := v4OpenFixture(t)
			mutate(p)
			_, err := deriveMigrationV4Descriptor(p, v4AliasBracket)
			require.Error(t, err)
		})
	}
}

func TestMigrationV4AuthorityRejectsWrongHoldRanges(t *testing.T) {
	for name, mutate := range map[string]func(*migrationV4OpenProof){
		"public-only target": func(p *migrationV4OpenProof) {
			p.TargetHold.Start, p.TargetHold.End = p.Route.Start, p.Route.End
		},
		"foreign staging": func(p *migrationV4OpenProof) {
			p.TargetHold.Start = distribution.MigrationStagedDataKeyPrefix(p.Job.JobID + 1)
			p.TargetHold.End = store.PrefixScanEnd(p.TargetHold.Start)
		},
		"unbounded staging": func(p *migrationV4OpenProof) { p.TargetHold.End = nil },
		"wrong source range": func(p *migrationV4OpenProof) {
			p.SourceHold.Start, p.SourceHold.End = p.TargetHold.Start, p.TargetHold.End
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := v4OpenFixture(t)
			mutate(p)
			// Even a receipt for these exact holds cannot authorize the wrong range.
			p.Binding.SourceHoldID = migrationV4HoldID(p.SourceHold)
			p.Binding.TargetHoldID = migrationV4HoldID(p.TargetHold)
			d, err := deriveMigrationV4Descriptor(p, v4AliasBracket)
			require.ErrorIs(t, err, errV4Authority)
			require.Nil(t, d)
		})
	}
}

func TestMigrationV4AuthoritySelector(t *testing.T) {
	p := v4OpenFixture(t)
	d, err := deriveMigrationV4Descriptor(p, v4AliasBracket)
	require.NoError(t, err)
	raw := store.LegacyListMetaDeltaKey([]byte("target-list"), 10, 0)
	for _, tc := range []struct {
		name             string
		value            []byte
		match, ambiguous bool
	}{
		{"base route", []byte("base"), true, false},
		{"delta route", store.MarshalListMetaDelta(store.ListMetaDelta{LenDelta: 1}), false, false},
		{"nil alias", nil, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			match, err := d.matchesVersion(raw, tc.value)
			require.Equal(t, tc.match, match)
			if tc.ambiguous {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
	// Recompute a self-consistent digest with the attacker's selector.
	for name, mutate := range map[string]func(*migrationV4Descriptor){
		"cleared NoReclaim":         func(f *migrationV4Descriptor) { f.noReclaim = false },
		"another staging namespace": func(f *migrationV4Descriptor) { f.privatePrefix = distribution.MigrationStagedDataKeyPrefix(6) },
		"all staging namespaces":    func(f *migrationV4Descriptor) { f.privatePrefix = distribution.MigrationStagedDataScanPrefix() },
		"user family":               func(f *migrationV4Descriptor) { f.bracket.Family = distribution.MigrationFamilyUser },
		"unknown family":            func(f *migrationV4Descriptor) { f.bracket.Family = 0 },
		"route check":               func(f *migrationV4Descriptor) { f.bracket.RequiresRouteKeyCheck = false },
		"decoded S3":                func(f *migrationV4Descriptor) { f.bracket.RequiresDecodedS3 = true },
		"prefix exclusions":         func(f *migrationV4Descriptor) { f.bracket.ExcludePrefixes = [][]byte{[]byte("x")} },
	} {
		t.Run(name, func(t *testing.T) {
			f := *d
			mutate(&f)
			h := proto.CloneOf(d.header)
			h.DescriptorDigest = nil
			wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(h)
			require.NoError(t, err)
			h.DescriptorDigest = f.digest(wire, p.Owner.DescriptorHash)
			require.False(t, bytes.Equal(h.DescriptorDigest, d.header.DescriptorDigest))
			_, err = validateMigrationV4Header(p, v4AliasBracket, h)
			require.Error(t, err)
		})
	}
}

func TestMigrationV4AuthorityUserAtAliasBounds(t *testing.T) {
	start := []byte(store.LegacyListMetaDeltaPrefix)
	p := v4OpenRangeFixture(t, start, store.PrefixScanEnd(start))
	user, err := deriveMigrationV4Descriptor(p, uint64(distribution.MigrationFamilyUser))
	require.NoError(t, err)
	alias, err := deriveMigrationV4Descriptor(p, v4AliasBracket)
	require.NoError(t, err)
	require.Equal(t, alias.header.PhysicalStart, user.header.PhysicalStart)
	require.Equal(t, alias.header.PhysicalEnd, user.header.PhysicalEnd)
	key := store.LegacyListMetaDeltaKey([]byte("target"), 10, 0)
	match, err := user.matchesVersion(key, nil)
	require.NoError(t, err)
	require.False(t, match)
	_, err = validateMigrationV4Header(p, v4AliasBracket, user.header)
	require.Error(t, err)
}

func TestMigrationV4AuthorityUnboundedEnd(t *testing.T) {
	p := v4OpenRangeFixture(t, []byte("m"), nil)
	d, err := deriveMigrationV4Descriptor(p, v4AliasBracket)
	require.NoError(t, err)
	require.Nil(t, d.header.RouteEnd)
	p.SourceHold.End = []byte{}
	_, err = validateMigrationV4Header(p, v4AliasBracket, d.header)
	require.Error(t, err)
}
