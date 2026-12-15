package adapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func manifestWire(t *testing.T, m proto.Message) []byte {
	t.Helper()
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
	require.NoError(t, err)
	return raw
}

func TestMigrationV4ManifestTransfer(t *testing.T) {
	ctx := t.Context()
	sourceProof := v4OpenRangeFixture(t, []byte("c"), []byte("m"))
	targetProof := v4OpenRangeFixture(t, []byte("c"), []byte("m"))
	manifest, err := distribution.PlanMigrationV4Manifest(sourceProof.Route.Start, sourceProof.Route.End)
	require.NoError(t, err)
	src, dst := store.NewMVCCStore(), store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, src.Close()) })
	t.Cleanup(func() { require.NoError(t, dst.Close()) })
	expected := map[uint32][]byte{
		distribution.MigrationFamilyUser:                []byte("key"),
		distribution.MigrationFamilyTxnIntent:           []byte("!txn|int|key"),
		distribution.MigrationFamilyTxnMeta:             []byte("!txn|meta|commit_ts_fence/enabled-user"),
		distribution.MigrationFamilyListMeta:            store.ListMetaKey([]byte("key")),
		distribution.MigrationFamilyListMetaDelta:       store.ListMetaDeltaKey([]byte("key"), 20, 0),
		distribution.MigrationFamilyLegacyListMetaDelta: store.LegacyListMetaDeltaKey([]byte("outside"), 20, 0),
	}
	for _, key := range expected {
		require.NoError(t, src.PutAt(ctx, key, []byte("payload"), 20, 90))
	}
	require.NoError(t, src.PutAt(ctx, []byte("!txn|meta|commit_ts_fence/enabled"), []byte{1}, 20, 0))
	enabled, err := kv.CommitTSFenceEnabled(ctx, src)
	require.NoError(t, err)
	require.True(t, enabled)
	aliasKey := expected[distribution.MigrationFamilyLegacyListMetaDelta]
	require.NoError(t, src.PutAt(ctx, aliasKey, store.MarshalListMetaDelta(store.ListMetaDelta{LenDelta: 1}), 25, 0))
	// Every resolver family really exists and has a transaction wrapper. A
	// completed empty txn or ordinary SQS stream must leave these with the resolver.
	for _, entry := range manifest.Entries() {
		if entry.Disposition == distribution.MigrationV4ResolverExcluded {
			key := append(bytes.Clone(entry.Start), "partition"...)
			require.NoError(t, src.PutAt(ctx, key, []byte("resolver"), 20, 0))
			require.NoError(t, src.PutAt(ctx, append([]byte("!txn|int|"), key...), []byte("intent"), 20, 0))
		}
	}
	for i, entry := range manifest.Entries() {
		t.Run(strconv.FormatUint(entry.BracketID, 10), func(t *testing.T) {
			id := entry.BracketID
			d, err := deriveMigrationV4Descriptor(sourceProof, id)
			if entry.Disposition != distribution.MigrationV4Export {
				require.ErrorIs(t, err, errV4Authority)
				_, err = deriveMigrationV4Descriptor(targetProof, id)
				require.ErrorIs(t, err, errV4Authority)
				return
			}
			require.NoError(t, err)
			local, err := validateMigrationV4Header(targetProof, id, d.header)
			require.NoError(t, err)
			header := manifestWire(t, &pb.MigrationV4AuthenticatedHeader{Header: d.header, AuthorityProof: []byte("fixture")})
			profile := store.MigrationV4PageLimits{ScanRows: 32, Rows: 16, KeyBytes: 4096, Bytes: 8192}
			authority := func(p *migrationV4OpenProof, desc *migrationV4Descriptor) store.MigrationV4TransferAuthority {
				return store.MigrationV4TransferAuthority{
					Codec:      migrationwire.Codec{},
					Projection: desc.storeProjection(),
					VerifyHeader: func(a *v4.AuthenticatedHeader) error {
						_, err := validateMigrationV4Header(p, id, migrationwire.WireJobHeader(a.Header))
						return err
					},
					PageProfile: func(context.Context, [32]byte) (store.MigrationV4PageLimits, error) { return profile, nil },
				}
			}
			source := authority(sourceProof, d)
			source.ResolveSource = func(context.Context, *v4.JobHeader) (store.MigrationV4SourceSelection, error) {
				return store.MigrationV4SourceSelection{OrdinaryMVCC: true}, nil
			}
			var wire, seal []byte
			var evidence store.MigrationV4PageEvidence
			srcMeta := testutil.RequireType[store.RaftControlMetadataStore](t, src)
			require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, src).ApplyRaftEntry(ctx, uint64(i+1), func(tx context.Context) error {
				session, err := store.OpenMigrationV4Transfer(tx, srcMeta, d.header.SourceGroupId, header, profile, source)
				require.NoError(t, err)
				wire, evidence, err = session.ExportPageEvidence(1, nil)
				require.NoError(t, err)
				end, err := session.SourceSeal()
				require.NoError(t, err)
				seal = manifestWire(t, migrationwire.WireSeal(end))
				return nil
			}))
			var page pb.MigrationV4Page
			require.NoError(t, pb.UnmarshalMigrationV4(wire, &page))
			require.True(t, page.Terminal)
			events := page.OrderedEvents.Events
			if entry.Family == distribution.MigrationFamilyLegacyListMetaDelta {
				require.Len(t, events, 2)
				require.Equal(t, aliasKey, events[0].RawKey)
				require.EqualValues(t, 25, events[0].OriginalTs)
				require.Equal(t, pb.MigrationV4EventKind_MIGRATION_V4_EVENT_KIND_ABSENT, events[0].Kind)
				events = events[1:]
			}
			if want := expected[entry.Family]; want != nil {
				require.Len(t, events, 1)
				e := events[0]
				require.Equal(t, want, e.RawKey)
				require.EqualValues(t, 20, e.OriginalTs)
				require.EqualValues(t, 90, e.ExpireAt)
				require.Equal(t, []byte("payload"), e.Payload)
			} else {
				require.Empty(t, page.OrderedEvents.Events)
			}
			target := authority(targetProof, local)
			target.SourcePageEvidence = func(context.Context, [32]byte, uint64, store.MigrationV4PageLimits) (store.MigrationV4PageEvidence, error) {
				return evidence, nil
			}
			dstMeta := testutil.RequireType[store.RaftControlMetadataStore](t, dst)
			index := uint64(i+1) * 2
			stageManifestHeader(t, dst, index-1, d.header.TargetGroupId, header, profile, target)
			require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, dst).ApplyRaftEntry(ctx, index, func(tx context.Context) error {
				session, err := store.OpenMigrationV4Transfer(tx, dstMeta, d.header.TargetGroupId, header, profile, target)
				require.NoError(t, err)
				if entry.Family == distribution.MigrationFamilyTxnIntent {
					conflict := &v4.Cursor{RawKey: expected[entry.Family], OriginalTS: 20}
					evidence.Skipped = append(evidence.Skipped, conflict)
					_, err = session.StagePage(wire, evidence.Digest)
					require.Error(t, err)
					evidence.Skipped = evidence.Skipped[:len(evidence.Skipped)-1]
				}
				_, err = session.StagePage(wire, evidence.Digest)
				require.NoError(t, err)
				return session.StageSeal(seal)
			}))
		})
	}
	for _, key := range expected {
		visible, err := dst.ExistsAt(ctx, key, 30)
		require.NoError(t, err)
		require.False(t, visible)
	}
}

func stageManifestHeader(t *testing.T, dst store.MVCCStore, index, group uint64, header []byte, profile store.MigrationV4PageLimits, auth store.MigrationV4TransferAuthority) {
	t.Helper()
	meta := testutil.RequireType[store.RaftControlMetadataStore](t, dst)
	applier := testutil.RequireType[store.RaftEntryApplier](t, dst)
	require.NoError(t, applier.ApplyRaftEntry(t.Context(), index, func(tx context.Context) error {
		session, err := store.OpenMigrationV4Transfer(tx, meta, group, header, profile, auth)
		if err != nil {
			return err
		}
		_, err = session.StageHeader()
		return err
	}))
}

func TestMigrationV4ManifestDecodedS3(t *testing.T) {
	start := s3keys.RoutePrefixForBucketAnyGeneration("bucket")
	p := v4OpenRangeFixture(t, start, store.PrefixScanEnd(start))
	intent, err := deriveMigrationV4Descriptor(p, uint64(distribution.MigrationFamilyTxnIntent))
	require.NoError(t, err)
	for family, key := range map[uint32]func(string) []byte{
		distribution.MigrationFamilyS3BucketMeta:       s3keys.BucketMetaKey,
		distribution.MigrationFamilyS3BucketGeneration: s3keys.BucketGenerationKey,
		distribution.MigrationFamilyS3BucketCleanup:    func(s string) []byte { return s3keys.BucketCleanupKey(s, 1) },
	} {
		d, err := deriveMigrationV4Descriptor(p, uint64(family))
		require.NoError(t, err)
		selector := d.storeProjection().SelectKey
		physical := v4OpenRangeFixture(t, d.bracket.Start, d.bracket.End)
		physicalBare, err := deriveMigrationV4Descriptor(physical, uint64(family))
		require.NoError(t, err)
		physicalIntent, err := deriveMigrationV4Descriptor(physical, uint64(distribution.MigrationFamilyTxnIntent))
		require.NoError(t, err)
		for bucket, want := range map[string]bool{"bucket": true, "bucket2": false} {
			got, err := selector(key(bucket))
			require.NoError(t, err)
			require.Equal(t, want, got)
			got, err = physicalBare.storeProjection().SelectKey(key(bucket))
			require.NoError(t, err)
			require.False(t, got)
			got, err = physicalIntent.storeProjection().SelectKey(append([]byte("!txn|int|"), key(bucket)...))
			require.NoError(t, err)
			require.False(t, got)
			got, err = intent.storeProjection().SelectKey(append([]byte("!txn|int|"), key(bucket)...))
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
		got, err := selector(d.bracket.Start)
		require.NoError(t, err)
		require.False(t, got)
	}
}

func TestMigrationV4S3ObjectRecovery(t *testing.T) {
	object := s3keys.RouteKey("b", 1, "o")
	p := v4OpenRangeFixture(t, object, store.PrefixScanEnd(object))
	src := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, src.Close()) })
	rows := []struct {
		key    []byte
		family uint32
	}{
		{s3keys.ObjectManifestKey("b", 1, "o"), distribution.MigrationFamilyS3ObjectManifest},
		{s3keys.MigrationIntentKey("b", 1, "o"), distribution.MigrationFamilyS3MigrationIntent},
	}
	for _, row := range rows {
		require.NoError(t, src.PutAt(t.Context(), row.key, []byte("pending"), 20, 0))
	}
	for _, row := range rows {
		page, _, seal := exportManifestFixture(t, src, p, row.family, 4)
		require.True(t, page.Terminal)
		require.EqualValues(t, 1, seal.EventCount)
		require.Len(t, page.OrderedEvents.Events, 1)
		e := page.OrderedEvents.Events[0]
		require.Equal(t, row.key, e.RawKey)
		require.EqualValues(t, 20, e.OriginalTs)
		require.Equal(t, []byte("pending"), e.Payload)
	}
}

func exportManifestFixture(t *testing.T, src store.MVCCStore, p *migrationV4OpenProof, family uint32, scanRows int) (*pb.MigrationV4Page, store.MigrationV4PageEvidence, *pb.MigrationV4Seal) {
	t.Helper()
	return exportManifestAt(t, src, p, family, scanRows, uint64(family))
}

func exportManifestAt(t *testing.T, src store.MVCCStore, p *migrationV4OpenProof, family uint32, scanRows int, index uint64) (*pb.MigrationV4Page, store.MigrationV4PageEvidence, *pb.MigrationV4Seal) {
	t.Helper()
	id := uint64(family)
	d, err := deriveMigrationV4Descriptor(p, id)
	require.NoError(t, err)
	header := manifestWire(t, &pb.MigrationV4AuthenticatedHeader{Header: d.header, AuthorityProof: []byte("fixture")})
	profile := store.MigrationV4PageLimits{ScanRows: scanRows, Rows: 4, KeyBytes: 512, Bytes: 4096}
	auth := store.MigrationV4TransferAuthority{
		Codec:      migrationwire.Codec{},
		Projection: d.storeProjection(),
		VerifyHeader: func(a *v4.AuthenticatedHeader) error {
			_, err := validateMigrationV4Header(p, id, migrationwire.WireJobHeader(a.Header))
			return err
		},
		ResolveSource: func(context.Context, *v4.JobHeader) (store.MigrationV4SourceSelection, error) {
			return store.MigrationV4SourceSelection{OrdinaryMVCC: true}, nil
		},
		PageProfile: func(context.Context, [32]byte) (store.MigrationV4PageLimits, error) { return profile, nil },
	}
	var evidence store.MigrationV4PageEvidence
	var seal *v4.Seal
	var wire []byte
	meta := testutil.RequireType[store.RaftControlMetadataStore](t, src)
	require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, src).ApplyRaftEntry(t.Context(), index, func(tx context.Context) error {
		session, err := store.OpenMigrationV4Transfer(tx, meta, d.header.SourceGroupId, header, profile, auth)
		require.NoError(t, err)
		wire, evidence, err = session.ExportPageEvidence(1, nil)
		require.NoError(t, err)
		seal, err = session.SourceSeal()
		return err
	}))
	var page pb.MigrationV4Page
	require.NoError(t, pb.UnmarshalMigrationV4(wire, &page))
	return &page, evidence, migrationwire.WireSeal(seal)
}

func TestMigrationV4UndecodableBucketMetaAndCommit(t *testing.T) {
	key := []byte("!s3|bucket|meta|plain")
	require.NoError(t, validatePublicMutationKey(key))
	commit := binary.BigEndian.AppendUint64(append([]byte("!txn|cmt|"), key...), 10)
	require.Equal(t, key, kv.RouteOwnershipKey(commit))
	p := v4OpenRangeFixture(t, key, store.PrefixScanEnd(key))
	src := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, src.Close()) })
	decision := binary.BigEndian.AppendUint64([]byte{1}, 20)
	require.NoError(t, src.PutAt(t.Context(), key, []byte("v"), 20, 0))
	require.NoError(t, src.PutAt(t.Context(), commit, decision, 20, 0))
	user, _, _ := exportManifestFixture(t, src, p, distribution.MigrationFamilyUser, 4)
	require.Empty(t, user.OrderedEvents.Events)
	for _, tc := range []struct {
		family uint32
		key    []byte
		value  []byte
	}{{distribution.MigrationFamilyTxnCommit, commit, decision}, {distribution.MigrationFamilyS3BucketMeta, key, []byte("v")}} {
		page, _, seal := exportManifestFixture(t, src, p, tc.family, 4)
		require.True(t, page.Terminal)
		require.EqualValues(t, 1, seal.EventCount)
		require.Len(t, page.OrderedEvents.Events, 1)
		require.Equal(t, tc.key, page.OrderedEvents.Events[0].RawKey)
		require.Equal(t, tc.value, page.OrderedEvents.Events[0].Payload)
	}
}

func TestMigrationV4IntentCursorPrivacy(t *testing.T) {
	start := s3keys.RoutePrefixForBucketAnyGeneration("b")
	p := v4OpenRangeFixture(t, start, store.PrefixScanEnd(start))
	key := s3keys.MigrationIntentKey("a", 1, "private-name")
	src := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, src.Close()) })
	require.NoError(t, src.PutAt(t.Context(), key, []byte("intent"), 20, 0))
	page, receipt, seal := exportManifestFixture(t, src, p, distribution.MigrationFamilyS3MigrationIntent, 1)
	raw := manifestWire(t, page)
	require.Equal(t, receipt.Digest, sha256.Sum256(raw))
	require.False(t, bytes.Contains(raw, []byte("private-name")))
	require.False(t, bytes.Contains(raw, key))
	require.Nil(t, page.NextCursor)
	require.Empty(t, receipt.Skipped)
	require.Empty(t, page.OrderedEvents.Events)
	require.True(t, page.Terminal)
	require.EqualValues(t, 1, seal.TerminalSequence)
}

func TestMigrationV4PostCutOtherRouteRetryAfterRestart(t *testing.T) {
	ctx := t.Context()
	start := s3keys.RoutePrefixForBucketAnyGeneration("b")
	p := v4OpenRangeFixture(t, start, store.PrefixScanEnd(start))
	p.Job.FenceTS, p.Binding.Cut = 40, 40
	const family = distribution.MigrationFamilyS3ObjectManifest
	dir := filepath.Join(t.TempDir(), "source")
	src, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	page, receipt, seal := exportManifestAt(t, src, p, family, 1, 1)
	require.True(t, page.Terminal)
	require.Empty(t, page.OrderedEvents.Events)
	require.EqualValues(t, 1, seal.TerminalSequence)

	dst := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, dst.Close()) })
	d, err := deriveMigrationV4Descriptor(p, uint64(family))
	require.NoError(t, err)
	header := manifestWire(t, &pb.MigrationV4AuthenticatedHeader{Header: d.header, AuthorityProof: []byte("fixture")})
	profile := store.MigrationV4PageLimits{ScanRows: 1, Rows: 4, KeyBytes: 512, Bytes: 4096}
	auth := store.MigrationV4TransferAuthority{
		Codec:      migrationwire.Codec{},
		Projection: d.storeProjection(),
		VerifyHeader: func(a *v4.AuthenticatedHeader) error {
			_, err := validateMigrationV4Header(p, uint64(family), migrationwire.WireJobHeader(a.Header))
			return err
		},
		PageProfile: func(context.Context, [32]byte) (store.MigrationV4PageLimits, error) { return profile, nil },
		SourcePageEvidence: func(context.Context, [32]byte, uint64, store.MigrationV4PageLimits) (store.MigrationV4PageEvidence, error) {
			return receipt, nil
		},
	}
	stage := func(index uint64, page *pb.MigrationV4Page, seal *pb.MigrationV4Seal) {
		t.Helper()
		meta := testutil.RequireType[store.RaftControlMetadataStore](t, dst)
		require.NoError(t, testutil.RequireType[store.RaftEntryApplier](t, dst).ApplyRaftEntry(ctx, index, func(tx context.Context) error {
			session, err := store.OpenMigrationV4Transfer(tx, meta, d.header.TargetGroupId, header, profile, auth)
			require.NoError(t, err)
			wire := manifestWire(t, page)
			_, err = session.StagePage(wire, sha256.Sum256(wire))
			require.NoError(t, err)
			if seal == nil {
				return nil
			}
			return session.StageSeal(manifestWire(t, seal))
		}))
	}
	stageManifestHeader(t, dst, 1, d.header.TargetGroupId, header, profile, auth)
	stage(2, page, nil)
	otherKey := s3keys.ObjectManifestKey("a", 1, "o")
	require.NoError(t, src.PutAt(ctx, otherKey, []byte("other"), 41, 0))
	require.NoError(t, src.Close())
	src, err = store.NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, src.Close()) })
	other, err := src.GetAt(ctx, otherKey, 41)
	require.NoError(t, err)
	require.Equal(t, []byte("other"), other)
	gotPage, gotReceipt, gotSeal := exportManifestAt(t, src, p, family, 1, 2)
	require.Equal(t, manifestWire(t, page), manifestWire(t, gotPage))
	require.Equal(t, receipt, gotReceipt)
	require.True(t, proto.Equal(seal, gotSeal))
	stage(3, gotPage, gotSeal)
}

func TestMigrationV4PeerLocalChunkBlobSeal(t *testing.T) {
	prefix := []byte(s3keys.ChunkBlobPrefix)
	proof := v4OpenRangeFixture(t, prefix, store.PrefixScanEnd(prefix))
	proof.Binding.NoPublicChunkBlobHistory = true // Both fixture histories contain only the local write below.
	empty, peer := store.NewMVCCStore(), store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, empty.Close()) })
	t.Cleanup(func() { require.NoError(t, peer.Close()) })
	require.NoError(t, peer.PutAt(t.Context(), s3keys.ChunkBlobKey([32]byte{1}), []byte("local"), 20, 0))
	wantPage, wantEvidence, wantSeal := exportManifestFixture(t, empty, proof, distribution.MigrationFamilyUser, 1)
	page, evidence, seal := exportManifestFixture(t, peer, proof, distribution.MigrationFamilyUser, 1)
	require.True(t, page.Terminal)
	require.Empty(t, evidence.Skipped)
	require.EqualValues(t, 1, seal.TerminalSequence)
	require.Zero(t, seal.EventCount)
	require.True(t, proto.Equal(wantPage, page))
	require.Equal(t, wantEvidence, evidence)
	require.True(t, proto.Equal(wantSeal, seal))
}

func TestMigrationV4MemoryControlSlot(t *testing.T) {
	src := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, src.Close()) })
	control := testutil.RequireType[store.ReplicatedControlStore](t, src)
	ok, err := control.ApplyReplicatedControlState(t.Context(), []byte(store.ReplicatedControlPrefix+"state"), []byte{1}, 1)
	require.NoError(t, err)
	require.True(t, ok)
	page, evidence, seal := exportManifestFixture(t, src, v4OpenFixture(t), distribution.MigrationFamilyTxnMeta, 1)
	require.True(t, page.Terminal)
	require.Empty(t, evidence.Skipped)
	require.EqualValues(t, 1, seal.TerminalSequence)
	require.Zero(t, seal.EventCount)
}

func TestMigrationV4ManifestMismatch(t *testing.T) {
	source, target := v4OpenFixture(t), v4OpenFixture(t)
	d, err := deriveMigrationV4Descriptor(source, uint64(distribution.MigrationFamilyUser))
	require.NoError(t, err)
	target.Binding.ManifestDigest = sha256.Sum256([]byte("another plan"))
	_, err = validateMigrationV4Header(target, d.header.BracketId, d.header)
	require.ErrorIs(t, err, errV4Authority)
	target = v4OpenFixture(t)
	for i, b := range target.Job.BracketProgress {
		if b.Family == distribution.MigrationFamilySQSPartitionedMessageGroup {
			target.Job.BracketProgress = append(target.Job.BracketProgress[:i], target.Job.BracketProgress[i+1:]...)
			break
		}
	}
	_, err = validateMigrationV4Header(target, d.header.BracketId, d.header)
	require.ErrorIs(t, err, errV4Authority)
}

func TestMigrationV4ResolverWrappers(t *testing.T) {
	p := v4OpenFixture(t)
	resolverKey := []byte("!sqs|msg|group|p|partition")
	for family, key := range map[uint32][]byte{
		distribution.MigrationFamilyTxnIntent:   append([]byte("!txn|int|"), resolverKey...),
		distribution.MigrationFamilyTxnMeta:     append([]byte("!txn|meta|"), resolverKey...),
		distribution.MigrationFamilyTxnCommit:   append(append([]byte("!txn|cmt|"), resolverKey...), make([]byte, 8)...),
		distribution.MigrationFamilyTxnRollback: append(append([]byte("!txn|rb|"), resolverKey...), make([]byte, 8)...),
		distribution.MigrationFamilyTxnSuccess:  kv.TxnSuccessMarkerKey(resolverKey, 1, 2, []byte("key")),
	} {
		d, err := deriveMigrationV4Descriptor(p, uint64(family))
		require.NoError(t, err)
		match, err := d.storeProjection().SelectKey(key)
		require.NoError(t, err)
		require.False(t, match)
		_, err = d.storeProjection().SelectKey(d.bracket.Start)
		require.ErrorIs(t, err, errV4Authority)
	}
}
