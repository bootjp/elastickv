package kv

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/internal/testutil"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestV4SourceRetirementWrappedAndDecodedOwnership(t *testing.T) {
	bucket := "bucket-a"
	route := s3keys.RoutePrefixForBucketAnyGeneration(bucket)
	h := &pb.MigrationV4JobHeader{RouteStart: route, RouteEnd: store.PrefixScanEnd(route)}
	aux := distribution.MigrationBracket{Family: distribution.MigrationFamilyS3BucketMeta, RequiresDecodedS3: true}
	require.True(t, matchesV4SourceVersion(h, aux, s3keys.BucketMetaKey(bucket), nil))
	require.False(t, matchesV4SourceVersion(h, aux, s3keys.BucketMetaKey("bucket-b"), nil))
	wrapper := distribution.MigrationBracket{Family: distribution.MigrationFamilyTxnIntent, RequiresRouteKeyCheck: true}
	require.True(t, matchesV4SourceVersion(h, wrapper, txnIntentKey(s3keys.BucketMetaKey(bucket)), nil))
	h.RouteStart, h.RouteEnd = nil, nil
	require.False(t, matchesV4SourceVersion(h, wrapper, txnIntentKey(partitionedSQSMsgDataKey("q", 2)), nil))
}

func TestV4SourceRetirementEmptyAliasValueUsesBaseRoute(t *testing.T) {
	b := distribution.MigrationBracket{Family: distribution.MigrationFamilyLegacyListMetaDelta, RequiresRouteKeyCheck: true}
	deltaKey := store.LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	for _, value := range [][]byte{nil, {}} {
		require.False(t, matchesV4SourceVersion(&pb.MigrationV4JobHeader{RouteStart: []byte("m"), RouteEnd: []byte("z")}, b, deltaKey, value))
		require.True(t, matchesV4SourceVersion(&pb.MigrationV4JobHeader{RouteStart: []byte("d"), RouteEnd: []byte("m")}, b, deltaKey, value))
	}
}

// This package links the production store. Even complete local NONOWNER
// evidence and the existing adoption marker cannot stand in for a receipt.
func TestV4SourceRetirementRequiresTwoGroupAuthority(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		t.Run(backend, func(t *testing.T) {
			st := store.NewMVCCStore()
			if backend == "pebble" {
				var err error
				st, err = store.NewPebbleStore(t.TempDir())
				require.NoError(t, err)
			}
			defer func() { require.NoError(t, st.Close()) }()
			f := newKVFSMWithHLC(st, NewHLC())
			enableCASApplyForTest(t, f)
			installSourceOwnershipForTest(t, f, 1)
			installCleanupCutoverForTest(t, f)
			digest := bytes.Repeat([]byte{1}, 32)
			frame, err := MarshalRetireV4SourceBracket(&pb.MigrationV4RetireSourceBracketRequest{SourceGroupId: 1,
				SourceLineage: digest, JobId: 11, BracketId: 1, ActivationDigest: digest, ManifestDigest: digest,
				HeaderDigest: digest, ReceiptDigest: digest})
			require.NoError(t, err)
			require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("live"), 10, 0))
			f.SetApplyIndex(14)
			require.ErrorIs(t, haltApplyOf(f.Apply(frame)), store.ErrMigrationCleanupCutover)
			if backend == "pebble" {
				requireCASProgress(t, f, 13)
			}
			metadata := testutil.RequireType[store.RaftControlMetadataReader](t, st)
			_, err = metadata.ReadRaftControlMetadata(t.Context(), []byte("version-retirement/v1"))
			require.ErrorIs(t, err, store.ErrKeyNotFound)
			row, err := st.GetAt(t.Context(), []byte("n"), 20)
			require.NoError(t, err)
			require.Equal(t, []byte("live"), row)
		})
	}
}
