package snapshotoffload

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	etcdraftengine "github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func TestPublishAndRestorePhysicalSnapshotRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	payload := []byte("EKVTHLC1opaque-physical-snapshot-payload")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 42, 7, []etcdraftengine.Peer{
		{NodeID: 1, ID: "n1", Address: "127.0.0.1:12001"},
		{NodeID: 2, ID: "n2", Address: "127.0.0.1:12002"},
	})
	store := newTestLocalStore(t, filepath.Join(root, "objects"))

	manifest, err := PublishPersistedSnapshot(ctx, PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "cluster-a",
		GroupID:       7,
		SourceCluster: "cluster-a",
		BinaryVersion: "test-version",
		CreatedAt:     time.Unix(100, 0).UTC(),
	})
	require.NoError(t, err)
	require.Equal(t, uint64(42), manifest.SnapshotIndex)
	require.Equal(t, uint64(7), manifest.SnapshotTerm)
	require.Equal(t, int64(len(payload)), manifest.Payload.Bytes)
	require.Equal(t, []uint64{1, 2}, manifest.ConfState.Voters)
	require.Contains(t, manifest.Payload.Key, "/v1/payloads/sha256/")
	require.Contains(t, manifest.ManifestKey, "/v1/groups/7/snapshots/")

	storedManifest := loadTestManifest(t, ctx, store, manifest.ManifestKey)
	require.Equal(t, manifest.Payload, storedManifest.Payload)

	payloadPath, err := store.pathForKey(manifest.Payload.Key)
	require.NoError(t, err)
	storedPayload, err := os.ReadFile(payloadPath)
	require.NoError(t, err)
	require.Equal(t, payload, storedPayload)

	restoreDataDir := filepath.Join(root, "restored")
	result, err := RestorePhysicalSnapshot(ctx, RestoreOptions{
		Store:       store,
		ManifestKey: manifest.ManifestKey,
		DataDir:     restoreDataDir,
		Peers: []etcdraftengine.Peer{
			{NodeID: 9, ID: "n9", Address: "127.0.0.1:19009"},
		},
		ExpectGroupID:       expectGroup(manifest.GroupID),
		ExpectSourceCluster: manifest.SourceCluster,
	})
	require.NoError(t, err)
	require.Equal(t, int64(len(payload)), result.PayloadBytes)
	require.Equal(t, manifest.Payload.SHA256, result.PayloadSHA256)
	required, err := raftbootstrap.DynamoReceiptFence(restoreDataDir)
	require.NoError(t, err)
	require.False(t, required)
	require.NoError(t, raftbootstrap.NewStore(restoreDataDir).RequireDynamoReceipts(nil))

	export, ok, err := etcdraftengine.OpenPersistedSnapshotExport(restoreDataDir)
	require.NoError(t, err)
	require.True(t, ok)
	defer func() { require.NoError(t, export.Close()) }()
	require.Equal(t, []uint64{9}, export.Metadata().ConfState.GetVoters())
	var restored bytes.Buffer
	n, err := export.WriteTo(&restored)
	require.NoError(t, err)
	require.Equal(t, int64(len(payload)), n)
	require.Equal(t, payload, restored.Bytes())
}

func TestPhysicalSnapshotPreservesRequiredFormats(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := t.TempDir()
	source := seedPhysicalSnapshot(t, root, []byte("EKVTHLC1receipt-fence-fixture"), 17, 4, singlePeer())
	objects := newTestLocalStore(t, filepath.Join(root, "objects"))
	opts := PublishOptions{Store: objects, DataDir: source, GroupID: 7, SourceCluster: "cluster-a"}
	first, err := PublishPersistedSnapshot(ctx, opts)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.RequiredFeatures{}, first.requiredFeatures())

	marker := filepath.Join(source, raftbootstrap.MarkerFile)
	require.NoError(t, os.WriteFile(marker, []byte("etcd+ddi1\n"), 0o600))
	enrolled, err := PublishPersistedSnapshot(ctx, opts)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.RequiredFeatures{DynamoReceipts: true}, enrolled.requiredFeatures())
	require.Equal(t, first.ManifestKey, enrolled.ManifestKey)
	require.Equal(t, first.Payload, enrolled.Payload)

	tso := *enrolled
	tso.GroupID = 0
	require.ErrorIs(t, validateManifest(tso), ErrInvalidOptions)
	tso.DynamoReceipts = false
	require.NoError(t, validateManifest(tso))
	tsoPublish := opts
	tsoPublish.GroupID = 0
	_, err = PublishPersistedSnapshot(ctx, tsoPublish)
	require.ErrorContains(t, err, "the TSO group cannot require a data group transaction format")

	require.NoError(t, os.WriteFile(marker, []byte("etcd+ddi1+own1\n"), 0o600))
	both, err := PublishPersistedSnapshot(ctx, opts)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.RequiredFeatures{DynamoReceipts: true, TxnOwners: true}, both.requiredFeatures())

	unfenced := seedPhysicalSnapshot(t, t.TempDir(), []byte("EKVTHLC1receipt-fence-fixture"), 17, 4, singlePeer())
	opts.DataDir = unfenced
	reused, err := PublishPersistedSnapshot(ctx, opts)
	require.NoError(t, err)
	require.Equal(t, both.requiredFeatures(), reused.requiredFeatures())

	dest := filepath.Join(root, "restored")
	_, err = RestorePhysicalSnapshot(ctx, RestoreOptions{
		Store:               objects,
		ManifestKey:         reused.ManifestKey,
		DataDir:             dest,
		Peers:               singlePeer(),
		ExpectGroupID:       expectGroup(7),
		ExpectSourceCluster: "cluster-a",
	})
	require.NoError(t, err)
	required, err := raftbootstrap.ReadRequiredFeatures(dest)
	require.NoError(t, err)
	require.Equal(t, both.requiredFeatures(), required)
}

func TestRestoreRejectsCorruptPayloadAndLeavesDestinationAbsent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	payload := []byte("EKVTHLC1payload-before-corruption")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 10, 3, singlePeer())
	store := newTestLocalStore(t, filepath.Join(root, "objects"))
	manifest, err := PublishPersistedSnapshot(ctx, PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "cluster-a",
		GroupID:       1,
		SourceCluster: "cluster-a",
	})
	require.NoError(t, err)
	payloadPath, err := store.pathForKey(manifest.Payload.Key)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(payloadPath, bytes.Repeat([]byte("x"), len(payload)), 0o600))

	restoreDataDir := filepath.Join(root, "restored")
	_, err = RestorePhysicalSnapshot(ctx, RestoreOptions{
		Store:               store,
		ManifestKey:         manifest.ManifestKey,
		DataDir:             restoreDataDir,
		Peers:               singlePeer(),
		ExpectGroupID:       expectGroup(manifest.GroupID),
		ExpectSourceCluster: manifest.SourceCluster,
	})
	require.ErrorIs(t, err, ErrIntegrity)
	_, statErr := os.Stat(restoreDataDir)
	require.True(t, os.IsNotExist(statErr))
}

type rejectingClaimStore struct {
	PublishStore
	rejectKey        string
	rejectErr        error
	payloadKey       string
	payloadDigest    string
	payloadClaimHeld bool
	cancelOnReject   context.CancelFunc
	operations       []string
}

type recordedPublicationClaim struct {
	ObjectClaim
	store *rejectingClaimStore
	key   string
}

func (c *recordedPublicationClaim) Release(ctx context.Context) error {
	c.store.operations = append(c.store.operations, "release "+c.key)
	return c.ObjectClaim.Release(ctx)
}

func (s *rejectingClaimStore) HeadObject(ctx context.Context, key string) (ObjectInfo, bool, error) {
	s.operations = append(s.operations, "head "+key)
	info, found, err := s.PublishStore.HeadObject(ctx, key)
	if found && key == s.payloadKey && s.payloadDigest != "" {
		info.SHA256 = s.payloadDigest
	}
	return info, found, err
}

func (s *rejectingClaimStore) GetObject(ctx context.Context, key string) (io.ReadCloser, ObjectInfo, error) {
	s.operations = append(s.operations, "get "+key)
	return s.PublishStore.GetObject(ctx, key)
}

func (s *rejectingClaimStore) PutObject(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectInfo, error) {
	s.operations = append(s.operations, "put "+key)
	return s.PublishStore.PutObject(ctx, key, body, opts)
}

func (s *rejectingClaimStore) RefreshObject(ctx context.Context, key string, body io.Reader, opts PutOptions) (ObjectInfo, error) {
	s.operations = append(s.operations, "refresh "+key)
	return s.PublishStore.RefreshObject(ctx, key, body, opts)
}

func (s *rejectingClaimStore) AcquireObjectClaim(ctx context.Context, key string) (ObjectClaim, error) {
	s.operations = append(s.operations, "claim "+key)
	if key != s.rejectKey {
		claim, err := s.PublishStore.AcquireObjectClaim(ctx, key)
		if err != nil {
			return nil, err
		}
		return &recordedPublicationClaim{ObjectClaim: claim, store: s, key: key}, nil
	}
	// A publisher must still own the payload when it tries to claim the manifest.
	_, held, err := s.PublishStore.HeadObject(ctx, objectClaimKey(s.payloadKey))
	if err != nil {
		return nil, err
	}
	s.payloadClaimHeld = held
	if s.cancelOnReject != nil {
		s.cancelOnReject()
	}
	return nil, s.rejectErr
}

func publicationObjectBytes(t *testing.T, store ObjectStore, key string) []byte {
	t.Helper()
	r, _, err := store.GetObject(t.Context(), key)
	require.NoError(t, err)
	data, err := io.ReadAll(r)
	require.NoError(t, r.Close())
	require.NoError(t, err)
	return data
}

func rejectedManifestOps(payload, manifest string, transfer ...string) []string {
	ops := []string{"claim " + payload, "head " + payload}
	ops = append(ops, transfer...)
	return append(ops, "claim "+manifest, "release "+payload)
}

func TestPublishStopsOnClaimFailure(t *testing.T) {
	t.Parallel()
	const prefix = "cluster-a"
	payload := []byte("EKVTHLC1claim-failure")
	payloadObject, err := payloadKey(prefix, hexSHA256Bytes(payload))
	require.NoError(t, err)
	manifestObject, err := manifestKey(prefix, 1, 11, 4)
	require.NoError(t, err)

	for _, tc := range []struct {
		name                 string
		rejectKey            string
		existing             bool
		headDigest           bool
		cancelOnReject       bool
		wantPayloadClaimHeld bool
		wantPayloadStored    bool
		wantOps              []string
	}{
		{name: "payload", rejectKey: payloadObject, wantOps: []string{"claim " + payloadObject}},
		{
			name: "manifest", rejectKey: manifestObject, wantPayloadClaimHeld: true, wantPayloadStored: true,
			wantOps: rejectedManifestOps(payloadObject, manifestObject, "put "+payloadObject),
		},
		{
			name: "canceled manifest", rejectKey: manifestObject, cancelOnReject: true,
			wantPayloadClaimHeld: true, wantPayloadStored: true,
			wantOps: rejectedManifestOps(payloadObject, manifestObject, "put "+payloadObject),
		},
		{
			name: "existing payload", rejectKey: payloadObject, existing: true, wantPayloadStored: true,
			wantOps: []string{"claim " + payloadObject},
		},
		{
			name: "existing manifest", rejectKey: manifestObject, existing: true,
			wantPayloadClaimHeld: true, wantPayloadStored: true,
			wantOps: rejectedManifestOps(payloadObject, manifestObject, "get "+payloadObject),
		},
		{
			name: "matching HEAD digest", rejectKey: manifestObject, existing: true, headDigest: true,
			wantPayloadClaimHeld: true, wantPayloadStored: true,
			wantOps: rejectedManifestOps(payloadObject, manifestObject),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			root := t.TempDir()
			local := newTestLocalStore(t, filepath.Join(root, "objects"))
			store := &rejectingClaimStore{
				PublishStore: local, rejectKey: tc.rejectKey,
				rejectErr: errors.New("claim rejected"), payloadKey: payloadObject,
			}
			opts := PublishOptions{
				Store: local, DataDir: seedPhysicalSnapshot(t, root, payload, 11, 4, singlePeer()),
				Prefix: prefix, GroupID: 1, SourceCluster: prefix,
			}
			var previousManifest []byte
			if tc.existing {
				_, err := PublishPersistedSnapshot(ctx, opts)
				require.NoError(t, err)
				previousManifest = publicationObjectBytes(t, local, manifestObject)
				require.Equal(t, payload, publicationObjectBytes(t, local, payloadObject))
			}

			if tc.headDigest {
				store.payloadDigest = hexSHA256Bytes(payload)
			}
			opts.Store = store
			publishCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			if tc.cancelOnReject {
				store.cancelOnReject = cancel
			}
			result, err := PublishPersistedSnapshot(publishCtx, opts)
			if tc.cancelOnReject {
				require.ErrorIs(t, publishCtx.Err(), context.Canceled)
			}
			require.ErrorIs(t, err, store.rejectErr)
			require.NotErrorIs(t, err, ErrObjectClaimed)
			require.Equal(t, tc.wantOps, store.operations)
			require.Nil(t, result)
			require.Equal(t, tc.wantPayloadClaimHeld, store.payloadClaimHeld)

			_, exists, err := local.HeadObject(ctx, manifestObject)
			require.NoError(t, err)
			require.Equal(t, tc.existing, exists)
			if tc.existing {
				require.Equal(t, previousManifest, publicationObjectBytes(t, local, manifestObject))
			}
			_, exists, err = local.HeadObject(ctx, payloadObject)
			require.NoError(t, err)
			require.Equal(t, tc.wantPayloadStored, exists)
			if exists {
				require.Equal(t, payload, publicationObjectBytes(t, local, payloadObject))
			}

			for _, key := range []string{payloadObject, manifestObject} {
				claim, err := local.AcquireObjectClaim(ctx, key)
				require.NoError(t, err)
				require.NoError(t, claim.Release(ctx))
			}
		})
	}
}

func TestPublishRejectsExistingPayloadMismatchBeforeManifest(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const prefix = "cluster-a"
	payload := []byte("EKVTHLC1payload-with-known-sha")
	payloadObject, err := payloadKey(prefix, hexSHA256Bytes(payload))
	require.NoError(t, err)
	manifestObject, err := manifestKey(prefix, 1, 11, 4)
	require.NoError(t, err)
	corrupt := bytes.Clone(payload)
	corrupt[len(corrupt)-1] ^= 1
	for _, tc := range []struct {
		name       string
		bad        []byte
		headDigest string
		wantGet    bool
	}{
		{name: "different size", bad: []byte("different-payload")},
		// Metadata can still name the expected digest when the length
		// reported independently by the object store is wrong.
		{name: "truncated with matching digest", bad: payload[:len(payload)-1], headDigest: hexSHA256Bytes(payload)},
		{name: "extended with matching digest", bad: append(bytes.Clone(payload), 0), headDigest: hexSHA256Bytes(payload)},
		{name: "wrong checksum", bad: corrupt, wantGet: true},
		{name: "wrong HEAD digest", bad: corrupt, headDigest: hexSHA256Bytes(corrupt)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			local := newTestLocalStore(t, filepath.Join(root, "objects"))
			_, err := local.PutObject(ctx, payloadObject, bytes.NewReader(tc.bad), PutOptions{
				Size: int64(len(tc.bad)), SHA256: hexSHA256Bytes(tc.bad),
			})
			require.NoError(t, err)
			store := &rejectingClaimStore{
				PublishStore: local, rejectKey: manifestObject,
				rejectErr: errors.New("unexpected manifest claim"), payloadKey: payloadObject,
				payloadDigest: tc.headDigest,
			}
			result, err := PublishPersistedSnapshot(ctx, PublishOptions{
				Store: store, DataDir: seedPhysicalSnapshot(t, root, payload, 11, 4, singlePeer()),
				Prefix: prefix, GroupID: 1, SourceCluster: prefix,
			})
			require.ErrorIs(t, err, ErrIntegrity)
			require.Nil(t, result)
			wantOps := []string{"claim " + payloadObject, "head " + payloadObject}
			if tc.wantGet {
				wantOps = append(wantOps, "get "+payloadObject)
			}
			wantOps = append(wantOps, "release "+payloadObject)
			require.Equal(t, wantOps, store.operations)
			require.Equal(t, tc.bad, publicationObjectBytes(t, local, payloadObject))
			_, exists, err := local.HeadObject(ctx, manifestObject)
			require.NoError(t, err)
			require.False(t, exists)
			claim, err := local.AcquireObjectClaim(ctx, payloadObject)
			require.NoError(t, err)
			require.NoError(t, claim.Release(ctx))
		})
	}
}

func TestPublishRejectsExistingManifestMismatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	payload := []byte("EKVTHLC1payload-with-conflicting-manifest")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 15, 8, singlePeer())
	store := newTestLocalStore(t, filepath.Join(root, "objects"))
	key, err := manifestKey("cluster-a", 1, 15, 8)
	require.NoError(t, err)
	bad := []byte(`{"schema_version":1}`)
	_, err = store.PutObject(ctx, key, bytes.NewReader(bad), PutOptions{
		Size:        int64(len(bad)),
		SHA256:      hexSHA256Bytes(bad),
		ContentType: "application/json",
	})
	require.NoError(t, err)

	_, err = PublishPersistedSnapshot(ctx, PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "cluster-a",
		GroupID:       1,
		SourceCluster: "cluster-a",
		CreatedAt:     time.Unix(200, 0).UTC(),
	})
	require.ErrorIs(t, err, ErrIntegrity)
}

func TestPublishReusesExistingObjectsWithoutHeadChecksum(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	payload := []byte("EKVTHLC1payload-reused-by-retry")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 16, 9, singlePeer())
	store := newTestLocalStore(t, filepath.Join(root, "objects"))
	opts := PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "cluster-a",
		GroupID:       1,
		SourceCluster: "cluster-a",
		CreatedAt:     time.Unix(300, 0).UTC(),
	}

	first, err := PublishPersistedSnapshot(ctx, opts)
	require.NoError(t, err)
	second, err := PublishPersistedSnapshot(ctx, opts)
	require.NoError(t, err)
	require.Equal(t, first.ManifestKey, second.ManifestKey)
	require.Equal(t, first.Payload.Key, second.Payload.Key)
	require.Equal(t, opts.CreatedAt.Add(time.Nanosecond), second.CreatedAt)
	require.NotEqual(t, first.ManifestSHA256, second.ManifestSHA256)

	third, err := PublishPersistedSnapshot(ctx, opts)
	require.NoError(t, err)
	require.Equal(t, first.ManifestKey, third.ManifestKey)
	require.Equal(t, first.Payload.Key, third.Payload.Key)
	require.Equal(t, opts.CreatedAt.Add(2*time.Nanosecond), third.CreatedAt)
	require.NotEqual(t, second.ManifestSHA256, third.ManifestSHA256)
}

func TestPublishReusesExistingManifestWhenCreatedAtOmitted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	payload := []byte("EKVTHLC1payload-retry-with-implicit-created-at")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 17, 10, singlePeer())
	store := newTestLocalStore(t, filepath.Join(root, "objects"))
	opts := PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "cluster-a",
		GroupID:       1,
		SourceCluster: "cluster-a",
	}

	first, err := PublishPersistedSnapshot(ctx, opts)
	require.NoError(t, err)
	firstCreatedAt := first.CreatedAt
	time.Sleep(time.Millisecond)
	second, err := PublishPersistedSnapshot(ctx, opts)
	require.NoError(t, err)
	require.Equal(t, first.ManifestKey, second.ManifestKey)
	require.Equal(t, firstCreatedAt.Add(time.Nanosecond), second.CreatedAt)
	require.NotEqual(t, first.ManifestSHA256, second.ManifestSHA256)
}

func TestPutManifestReusesExistingManifestAfterCreateConflict(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := newTestLocalStore(t, filepath.Join(t.TempDir(), "objects"))
	key, err := manifestKey("cluster-a", 1, 20, 13)
	require.NoError(t, err)
	payloadSHA := hexSHA256Bytes([]byte("payload"))
	existing := Manifest{
		SchemaVersion: ManifestSchemaVersion,
		CreatedAt:     time.Unix(400, 0).UTC(),
		SourceCluster: "cluster-a",
		GroupID:       1,
		SnapshotIndex: 20,
		SnapshotTerm:  13,
		ConfState: ManifestConfState{
			Voters: []uint64{1},
		},
		Payload: PayloadDescriptor{
			Key:    "cluster-a/v1/payloads/test.fsm",
			Bytes:  int64(len("payload")),
			SHA256: payloadSHA,
		},
		ManifestKey: key,
	}
	data, _, err := existing.MarshalCanonical()
	require.NoError(t, err)
	_, err = store.PutObject(ctx, key, bytes.NewReader(data), PutOptions{
		Size:        int64(len(data)),
		SHA256:      hexSHA256Bytes(data),
		ContentType: "application/json",
	})
	require.NoError(t, err)

	candidate := existing
	candidate.CreatedAt = time.Unix(401, 0).UTC()
	lost := errors.New("leadership lost during create conflict")
	checks := 0
	racingAfterDemotion := &headMissOnceStore{PublishStore: store, key: key}
	err = putManifest(ctx, racingAfterDemotion, &candidate, true, func(context.Context) error {
		checks++
		if checks > 1 {
			return lost
		}
		return nil
	})
	require.ErrorIs(t, err, lost)
	require.Equal(t, 2, checks)
	unchanged, err := LoadManifest(ctx, store, key)
	require.NoError(t, err)
	require.Equal(t, existing.CreatedAt, unchanged.CreatedAt)

	candidate = existing
	candidate.CreatedAt = time.Unix(401, 0).UTC()
	candidate.DynamoReceipts = true
	racingStore := &headMissOnceStore{PublishStore: store, key: key}
	require.NoError(t, putManifest(ctx, racingStore, &candidate, true, nil))
	require.Equal(t, existing.CreatedAt.Add(time.Nanosecond), candidate.CreatedAt)
	require.NotEmpty(t, candidate.ManifestSHA256)
	reused, err := LoadManifest(ctx, store, key)
	require.NoError(t, err)
	require.True(t, reused.DynamoReceipts)
}

func TestDecodeManifestRejectsInvalidConfStateMembership(t *testing.T) {
	t.Parallel()
	base := testManifestForValidation(t)
	testCases := []ManifestConfState{
		{Voters: nil},
		{Voters: []uint64{0}},
		{Voters: []uint64{1, 1}},
		{Voters: []uint64{1}, Learners: []uint64{2, 2}},
		{Voters: []uint64{1}, VotersOutgoing: []uint64{2, 2}, LearnersNext: []uint64{2}},
		{Voters: []uint64{1}, VotersOutgoing: []uint64{2}, LearnersNext: []uint64{2, 2}},
		{Voters: []uint64{1}, Learners: []uint64{1}},
		{Voters: []uint64{1}, VotersOutgoing: []uint64{1}, LearnersNext: []uint64{1}},
		{Voters: []uint64{1}, VotersOutgoing: []uint64{1}, LearnersNext: []uint64{2}},
		{Voters: []uint64{1}, AutoLeave: true},
	}
	for _, confState := range testCases {
		manifest := base
		manifest.ConfState = confState
		raw, _, err := manifest.MarshalCanonical()
		require.NoError(t, err)
		_, err = DecodeManifest(raw)
		require.ErrorIs(t, err, ErrInvalidOptions)
	}
}

func TestDecodeManifestAcceptsJointConsensusConfState(t *testing.T) {
	t.Parallel()
	manifest := testManifestForValidation(t)
	manifest.ConfState = ManifestConfState{
		Voters:         []uint64{1, 2},
		VotersOutgoing: []uint64{1, 3},
		LearnersNext:   []uint64{3},
		AutoLeave:      true,
	}
	raw, _, err := manifest.MarshalCanonical()
	require.NoError(t, err)
	decoded, err := DecodeManifest(raw)
	require.NoError(t, err)
	require.Equal(t, manifest.ConfState, decoded.ConfState)
}

func TestPublishRejectsEveryGroupWithoutSourceClusterBeforePayload(t *testing.T) {
	t.Parallel()
	for _, groupID := range []uint64{0, 7} {
		t.Run(fmt.Sprintf("group-%d", groupID), func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			payload := []byte("EKVTHLC1payload-invalid-source-cluster")
			sourceDataDir := seedPhysicalSnapshot(t, root, payload, 18, 11, singlePeer())
			store := newTestLocalStore(t, filepath.Join(root, "objects"))

			_, err := PublishPersistedSnapshot(ctx, PublishOptions{
				Store:   store,
				DataDir: sourceDataDir,
				Prefix:  "cluster-a",
				GroupID: groupID,
			})
			require.ErrorIs(t, err, ErrInvalidOptions)

			payloadKey, err := payloadKey("cluster-a", hexSHA256Bytes(payload))
			require.NoError(t, err)
			_, ok, err := store.HeadObject(ctx, payloadKey)
			require.NoError(t, err)
			require.False(t, ok)
		})
	}
}

func TestPublishUsesDataDirLocalSpoolByDefault(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	payload := []byte("EKVTHLC1payload-spooled-near-data-dir")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 19, 12, singlePeer())
	store := newTestLocalStore(t, filepath.Join(root, "objects"))

	_, err := PublishPersistedSnapshot(ctx, PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "cluster-a",
		GroupID:       1,
		SourceCluster: "cluster-a",
	})
	require.NoError(t, err)
	require.DirExists(t, filepath.Join(filepath.Dir(sourceDataDir), ".snapshot-offload-spool"))
}

func TestLoadManifestRejectsStaleSelfHash(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	payload := []byte("EKVTHLC1payload-for-stale-manifest-hash")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 12, 5, singlePeer())
	store := newTestLocalStore(t, filepath.Join(root, "objects"))
	manifest, err := PublishPersistedSnapshot(ctx, PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "cluster-a",
		GroupID:       1,
		SourceCluster: "cluster-a",
	})
	require.NoError(t, err)
	manifestPath, err := store.pathForKey(manifest.ManifestKey)
	require.NoError(t, err)
	raw, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	var body map[string]any
	require.NoError(t, json.Unmarshal(raw, &body))
	body["snapshot_index"] = float64(99)
	tampered, err := json.MarshalIndent(body, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(manifestPath, append(tampered, '\n'), 0o600))

	_, err = LoadManifest(ctx, store, manifest.ManifestKey)
	require.ErrorIs(t, err, ErrIntegrity)
}

func TestRestoreInlineManifestRejectsStaleSelfHashBeforePayloadDownload(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	payload := []byte("EKVTHLC1payload-for-inline-stale-manifest-hash")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 21, 14, singlePeer())
	store := newTestLocalStore(t, filepath.Join(root, "objects"))
	manifest, err := PublishPersistedSnapshot(ctx, PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "cluster-a",
		GroupID:       1,
		SourceCluster: "cluster-a",
	})
	require.NoError(t, err)
	tampered := *manifest
	tampered.SnapshotIndex++
	tracked := &countingObjectStore{ObjectStore: store}

	_, err = RestorePhysicalSnapshot(ctx, RestoreOptions{
		Store:               tracked,
		Manifest:            &tampered,
		DataDir:             filepath.Join(root, "restored"),
		Peers:               singlePeer(),
		ExpectGroupID:       expectGroup(tampered.GroupID),
		ExpectSourceCluster: tampered.SourceCluster,
	})
	require.ErrorIs(t, err, ErrIntegrity)
	require.Zero(t, tracked.getObjectCalls)
}

func TestLoadManifestRejectsOversizedBody(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := newTestLocalStore(t, filepath.Join(t.TempDir(), "objects"))
	key := "cluster-a/v1/groups/1/snapshots/oversized.json"
	body := bytes.Repeat([]byte("x"), maxManifestBytes+1)
	_, err := store.PutObject(ctx, key, bytes.NewReader(body), PutOptions{
		Size:        int64(len(body)),
		SHA256:      hexSHA256Bytes(body),
		ContentType: "application/json",
	})
	require.NoError(t, err)

	_, err = LoadManifest(ctx, store, key)
	require.ErrorIs(t, err, ErrInvalidOptions)
}

func TestLocalStoreRejectsParentDirectoryKeys(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := newTestLocalStore(t, filepath.Join(t.TempDir(), "objects"))
	emptySHA := hexSHA256Bytes(nil)

	_, err := store.PutObject(ctx, "..", bytes.NewReader(nil), PutOptions{SHA256: emptySHA})
	require.ErrorIs(t, err, ErrInvalidOptions)
	_, err = store.PutObject(ctx, "a/../..", bytes.NewReader(nil), PutOptions{SHA256: emptySHA})
	require.ErrorIs(t, err, ErrInvalidOptions)
}

func TestLocalStoreHeadObjectUsesStatMetadata(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := newTestLocalStore(t, filepath.Join(t.TempDir(), "objects"))
	body := []byte("metadata-only-head")
	key := "cluster-a/v1/payloads/test.fsm"
	putInfo, err := store.PutObject(ctx, key, bytes.NewReader(body), PutOptions{
		Size:        int64(len(body)),
		SHA256:      hexSHA256Bytes(body),
		ContentType: "application/octet-stream",
	})
	require.NoError(t, err)
	require.Equal(t, hexSHA256Bytes(body), putInfo.SHA256)

	headInfo, ok, err := store.HeadObject(ctx, key)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(len(body)), headInfo.Size)
	require.Empty(t, headInfo.SHA256)

	reader, getInfo, err := store.GetObject(ctx, key)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	require.Equal(t, int64(len(body)), getInfo.Size)
	require.Empty(t, getInfo.SHA256)
	got, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, body, got)
}

func TestPublishHonorsCancelledContextWhileSpooling(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	root := t.TempDir()
	payload := []byte("EKVTHLC1payload-cancelled-before-spool")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 13, 6, singlePeer())
	store := newTestLocalStore(t, filepath.Join(root, "objects"))

	_, err := PublishPersistedSnapshot(ctx, PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "cluster-a",
		GroupID:       1,
		SourceCluster: "cluster-a",
	})
	require.ErrorIs(t, err, context.Canceled)
}

func TestRestorePreflightsExistingDestinationBeforePayloadDownload(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	payload := []byte("EKVTHLC1payload-before-existing-destination")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 14, 7, singlePeer())
	store := newTestLocalStore(t, filepath.Join(root, "objects"))
	manifest, err := PublishPersistedSnapshot(ctx, PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "cluster-a",
		GroupID:       1,
		SourceCluster: "cluster-a",
	})
	require.NoError(t, err)
	payloadPath, err := store.pathForKey(manifest.Payload.Key)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(payloadPath, []byte("corrupt"), 0o600))
	restoreDataDir := filepath.Join(root, "restored")
	require.NoError(t, os.Mkdir(restoreDataDir, 0o755))

	_, err = RestorePhysicalSnapshot(ctx, RestoreOptions{
		Store:               store,
		ManifestKey:         manifest.ManifestKey,
		DataDir:             restoreDataDir,
		Peers:               singlePeer(),
		ExpectGroupID:       expectGroup(manifest.GroupID),
		ExpectSourceCluster: manifest.SourceCluster,
	})
	require.ErrorIs(t, err, etcdraftengine.ErrExternalSnapshotRestoreExists)
}

func TestRestoreRejectsInvalidPeersBeforePayloadDownload(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	payload := []byte("EKVTHLC1payload-invalid-restore-peers")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 22, 15, singlePeer())
	store := newTestLocalStore(t, filepath.Join(root, "objects"))
	manifest, err := PublishPersistedSnapshot(ctx, PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "cluster-a",
		GroupID:       1,
		SourceCluster: "cluster-a",
	})
	require.NoError(t, err)
	tracked := &countingObjectStore{ObjectStore: store}

	_, err = RestorePhysicalSnapshot(ctx, RestoreOptions{
		Store:    tracked,
		Manifest: manifest,
		DataDir:  filepath.Join(root, "restored"),
		Peers: []etcdraftengine.Peer{
			{NodeID: 0, ID: "n0", Address: "127.0.0.1:12000"},
		},
		ExpectGroupID:       expectGroup(manifest.GroupID),
		ExpectSourceCluster: manifest.SourceCluster,
	})
	require.ErrorIs(t, err, ErrInvalidOptions)
	require.Zero(t, tracked.getObjectCalls)
}

func TestRestoreHonorsCancelledContextBeforePayloadDownload(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	root := t.TempDir()
	payload := []byte("EKVTHLC1payload-cancelled-before-restore-download")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 23, 16, singlePeer())
	store := newTestLocalStore(t, filepath.Join(root, "objects"))
	manifest, err := PublishPersistedSnapshot(context.Background(), PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "cluster-a",
		GroupID:       1,
		SourceCluster: "cluster-a",
	})
	require.NoError(t, err)
	tracked := &countingObjectStore{ObjectStore: store}

	_, err = RestorePhysicalSnapshot(ctx, RestoreOptions{
		Store:               tracked,
		Manifest:            manifest,
		DataDir:             filepath.Join(root, "restored"),
		Peers:               singlePeer(),
		ExpectGroupID:       expectGroup(manifest.GroupID),
		ExpectSourceCluster: manifest.SourceCluster,
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, tracked.getObjectCalls)
}

func TestPrepareRestoreDownloadDirCreatesParentAndCleansOnlyStaleDirs(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dataDir := filepath.Join(root, "missing-parent", "restored")

	downloadDir, err := prepareRestoreDownloadDir(dataDir)
	require.NoError(t, err)
	require.DirExists(t, filepath.Dir(dataDir))
	require.Contains(t, downloadDir, filepath.Dir(dataDir))
	require.NoError(t, os.RemoveAll(downloadDir))

	parent := filepath.Dir(dataDir)
	activeDir := filepath.Join(parent, ".snapshot-offload-restore-active")
	require.NoError(t, os.MkdirAll(activeDir, 0o755))
	staleDir := filepath.Join(parent, ".snapshot-offload-restore-stale")
	require.NoError(t, os.MkdirAll(staleDir, 0o755))
	oldTime := time.Now().Add(-restoreTempDirStaleAfter - time.Hour)
	require.NoError(t, os.Chtimes(staleDir, oldTime, oldTime))
	downloadDir, err = prepareRestoreDownloadDir(dataDir)
	require.NoError(t, err)
	defer func() { require.NoError(t, os.RemoveAll(downloadDir)) }()
	require.DirExists(t, activeDir)
	require.NoError(t, os.RemoveAll(activeDir))
	_, err = os.Stat(staleDir)
	require.True(t, os.IsNotExist(err))
}

func testManifestForValidation(t *testing.T) Manifest {
	t.Helper()
	payloadSHA := hexSHA256Bytes([]byte("payload"))
	key, err := manifestKey("cluster-a", 1, 20, 13)
	require.NoError(t, err)
	return Manifest{
		SchemaVersion: ManifestSchemaVersion,
		CreatedAt:     time.Unix(400, 0).UTC(),
		SourceCluster: "cluster-a",
		GroupID:       1,
		SnapshotIndex: 20,
		SnapshotTerm:  13,
		ConfState: ManifestConfState{
			Voters: []uint64{1},
		},
		Payload: PayloadDescriptor{
			Key:    "cluster-a/v1/payloads/test.fsm",
			Bytes:  int64(len("payload")),
			SHA256: payloadSHA,
		},
		ManifestKey: key,
	}
}

func seedPhysicalSnapshot(
	t *testing.T,
	root string,
	payload []byte,
	index uint64,
	term uint64,
	peers []etcdraftengine.Peer,
) string {
	t.Helper()
	input := filepath.Join(root, "source.fsm")
	require.NoError(t, os.WriteFile(input, payload, 0o600))
	dataDir := filepath.Join(root, "source-raft")
	_, err := etcdraftengine.PreparePhysicalSnapshotRestore(etcdraftengine.PhysicalSnapshotRestoreOptions{
		InputFSMPath: input,
		DataDir:      dataDir,
		Index:        index,
		Term:         term,
		Peers:        peers,
	})
	require.NoError(t, err)
	return dataDir
}

func newTestLocalStore(t *testing.T, root string) *LocalStore {
	t.Helper()
	store, err := NewLocalStore(root)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func loadTestManifest(t *testing.T, ctx context.Context, store ObjectStore, key string) Manifest {
	t.Helper()
	body, _, err := store.GetObject(ctx, key)
	require.NoError(t, err)
	defer func() { require.NoError(t, body.Close()) }()
	raw, err := io.ReadAll(body)
	require.NoError(t, err)
	manifest, err := DecodeManifest(raw)
	require.NoError(t, err)
	return manifest
}

type countingObjectStore struct {
	ObjectStore
	getObjectCalls int
}

func (s *countingObjectStore) GetObject(ctx context.Context, key string) (io.ReadCloser, ObjectInfo, error) {
	s.getObjectCalls++
	return s.ObjectStore.GetObject(ctx, key)
}

type headMissOnceStore struct {
	PublishStore
	key  string
	miss bool
}

func (s *headMissOnceStore) HeadObject(ctx context.Context, key string) (ObjectInfo, bool, error) {
	if !s.miss && normalizeObjectKey(key) == normalizeObjectKey(s.key) {
		s.miss = true
		return ObjectInfo{}, false, nil
	}
	return s.PublishStore.HeadObject(ctx, key)
}

func singlePeer() []etcdraftengine.Peer {
	return []etcdraftengine.Peer{{NodeID: 1, ID: "n1", Address: "127.0.0.1:12001"}}
}

// headOrderingStore records the order of remote calls so a test can
// prove the leadership recheck happens after the manifest absence
// probe rather than before it.
type headOrderingStore struct {
	PublishStore
	manifestKey string
	calls       []string
}

func (s *headOrderingStore) HeadObject(ctx context.Context, key string) (ObjectInfo, bool, error) {
	if key == s.manifestKey {
		s.calls = append(s.calls, "head-manifest")
	}
	return s.PublishStore.HeadObject(ctx, key)
}

func (s *headOrderingStore) PutObject(
	ctx context.Context, key string, body io.Reader, opts PutOptions,
) (ObjectInfo, error) {
	if key == s.manifestKey {
		s.calls = append(s.calls, "put-manifest")
	}
	return s.PublishStore.PutObject(ctx, key, body, opts)
}

// TestPublishVerifiesLeadershipAfterTheManifestAbsenceProbe pins the §4
// ordering. The absence probe is a remote read with latency nothing in
// the caller controls; checking leadership before it leaves a window in
// which a node demoted during that read still commits a manifest —
// exactly the guarantee the scheduler exists to provide.
func TestPublishVerifiesLeadershipAfterTheManifestAbsenceProbe(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	payload := []byte("EKVTHLC1ordering-payload")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 31, 6, singlePeer())
	local := newTestLocalStore(t, filepath.Join(root, "objects"))

	key, err := manifestKey("cluster-a", 1, 31, 6)
	require.NoError(t, err)
	ordering := &headOrderingStore{PublishStore: local, manifestKey: key}

	var verifiedAfter []string
	_, err = PublishPersistedSnapshot(ctx, PublishOptions{
		Store:         ordering,
		DataDir:       sourceDataDir,
		Prefix:        "cluster-a",
		GroupID:       1,
		SourceCluster: "cluster-a",
		VerifyLeader: func(context.Context) error {
			// Snapshot the calls seen so far at verification time.
			verifiedAfter = append([]string(nil), ordering.calls...)
			return nil
		},
	})
	require.NoError(t, err)

	require.Contains(t, verifiedAfter, "head-manifest",
		"leadership must be re-verified AFTER the manifest absence probe")
	require.NotContains(t, verifiedAfter, "put-manifest",
		"and before the manifest object is created")
}

// expectGroup is the RestoreOptions.ExpectGroupID helper. The field is a
// pointer because group 0 is a real group (the dedicated TSO group), so zero
// cannot double as "not supplied".
func expectGroup(groupID uint64) *uint64 {
	return &groupID
}

// TestCleanStaleSpoolFilesRemovesOrphansFromAKilledProcess covers the spool
// leak.
//
// spoolExport removes its file with a defer, which never runs if the process is
// killed or the host loses power mid-publish. Nothing else removed them, so
// repeated crashes during large snapshots accumulated full payload copies until
// the spool volume filled.
func TestCleanStaleSpoolFilesRemovesOrphansFromAKilledProcess(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	orphan := filepath.Join(dir, "elastickv-snapshot-offload-123456.fsm")
	require.NoError(t, os.WriteFile(orphan, []byte("payload"), 0o600))

	// Files that are not spool files must be left alone: the spool dir can be
	// shared, and deleting an unrelated file would be far worse than the leak.
	unrelated := filepath.Join(dir, "keep-me.txt")
	require.NoError(t, os.WriteFile(unrelated, []byte("data"), 0o600))
	manifest := filepath.Join(dir, "manifest.json")
	require.NoError(t, os.WriteFile(manifest, []byte("{}"), 0o600))

	removed, err := CleanStaleSpoolFiles(dir, time.Now().Add(time.Minute))
	require.NoError(t, err)
	require.Equal(t, []string{orphan}, removed)

	require.NoFileExists(t, orphan)
	require.FileExists(t, unrelated)
	require.FileExists(t, manifest)
}

// A file newer than the cutoff may belong to a concurrently running publish, so
// it must survive: deleting it would break a live upload to fix a leak.
func TestCleanStaleSpoolFilesSparesAFileNewerThanTheCutoff(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	inFlight := filepath.Join(dir, "elastickv-snapshot-offload-inflight.fsm")
	require.NoError(t, os.WriteFile(inFlight, []byte("partial"), 0o600))

	removed, err := CleanStaleSpoolFiles(dir, time.Now().Add(-time.Hour))
	require.NoError(t, err)
	require.Empty(t, removed)
	require.FileExists(t, inFlight)
}

// A missing spool dir is not an error: offload may never have run.
func TestCleanStaleSpoolFilesToleratesAMissingDirectory(t *testing.T) {
	t.Parallel()

	removed, err := CleanStaleSpoolFiles(filepath.Join(t.TempDir(), "absent"), time.Now())
	require.NoError(t, err)
	require.Empty(t, removed)
}

func TestCleanStaleSpoolFilesRequiresADirectory(t *testing.T) {
	t.Parallel()

	_, err := CleanStaleSpoolFiles("  ", time.Now())
	require.ErrorIs(t, err, ErrInvalidOptions)
}

// TestSpoolDirForMatchesWhatAPublishUses pins that a caller cleaning the spool
// dir targets the same directory a publish writes into -- a cleaner pointed at
// the wrong path silently does nothing.
func TestSpoolDirForMatchesWhatAPublishUses(t *testing.T) {
	t.Parallel()

	require.Equal(t,
		filepath.Join("/srv", "raft", ".snapshot-offload-spool"),
		SpoolDirFor("", "/srv/raft/n1"),
		"the default spool dir is a sibling of the data dir, so it shares its filesystem "+
			"and the spooled payload can be renamed rather than copied")
	require.Equal(t, filepath.Clean("/spool"), SpoolDirFor("/spool", "/srv/raft/n1"),
		"an explicit spool dir wins")
}

// TestRestoreRejectsAnotherClustersManifestBeforeTheDownload pins that the
// cluster check, like the group check, runs before the payload download and
// before the destination is created.
func TestRestoreRejectsAnotherClustersManifestBeforeTheDownload(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	payload := []byte("EKVTHLC1payload-for-cross-cluster-restore")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 31, 11, singlePeer())
	store := newTestLocalStore(t, filepath.Join(root, "objects"))
	manifest, err := PublishPersistedSnapshot(ctx, PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "shared-bucket",
		GroupID:       1,
		SourceCluster: "cluster-b",
	})
	require.NoError(t, err)

	tracked := &countingObjectStore{ObjectStore: store}
	dest := filepath.Join(root, "restored")
	_, err = RestorePhysicalSnapshot(ctx, RestoreOptions{
		Store:    tracked,
		Manifest: manifest,
		DataDir:  dest,
		Peers:    singlePeer(),
		// The group MATCHES; only the cluster identity differs, which is the
		// case the group check alone cannot catch.
		ExpectGroupID:                expectGroup(manifest.GroupID),
		ExpectSourceCluster:          "cluster-a",
		AllowLegacySourceClusterless: true,
	})
	require.ErrorIs(t, err, ErrRestoreSourceClusterMismatch)
	require.Zero(t, tracked.getObjectCalls,
		"the payload must not be downloaded for a manifest from another cluster")
	_, statErr := os.Stat(dest)
	require.True(t, os.IsNotExist(statErr), "the destination must not be created")
}

func TestRestoreLegacySourceClusterlessManifestRequiresExplicitOverride(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	payload := []byte("EKVTHLC1legacy-source-clusterless-payload")
	sourceDataDir := seedPhysicalSnapshot(t, root, payload, 32, 12, singlePeer())
	store := newTestLocalStore(t, filepath.Join(root, "objects"))
	manifest, err := PublishPersistedSnapshot(ctx, PublishOptions{
		Store:         store,
		DataDir:       sourceDataDir,
		Prefix:        "legacy",
		GroupID:       1,
		SourceCluster: "cluster-a",
	})
	require.NoError(t, err)

	legacy := *manifest
	legacy.SourceCluster = ""
	_, legacy.ManifestSHA256, err = legacy.MarshalCanonical()
	require.NoError(t, err)

	base := RestoreOptions{
		Store:               store,
		Manifest:            &legacy,
		Peers:               singlePeer(),
		ExpectGroupID:       expectGroup(legacy.GroupID),
		ExpectSourceCluster: "cluster-a",
	}
	withoutOverride := base
	withoutOverride.DataDir = filepath.Join(root, "without-override")
	_, err = RestorePhysicalSnapshot(ctx, withoutOverride)
	require.ErrorIs(t, err, ErrRestoreSourceClusterMismatch)

	withOverride := base
	withOverride.DataDir = filepath.Join(root, "with-override")
	withOverride.AllowLegacySourceClusterless = true
	_, err = RestorePhysicalSnapshot(ctx, withOverride)
	require.NoError(t, err)
}

// TestCleanStaleSpoolFilesTreatsTheDirectoryAsAPathNotAPattern is the glob
// regression.
//
// filepath.Glob interprets the whole joined path as a pattern, so a configured
// spool dir containing a metacharacter — /tmp/spool[12] — matched /tmp/spool1
// and /tmp/spool2 and deleted the spool files under THOSE, while the directory
// the operator actually configured was never examined. A configured path is a
// path.
func TestCleanStaleSpoolFilesTreatsTheDirectoryAsAPathNotAPattern(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	// The configured directory, whose name contains glob metacharacters.
	configured := filepath.Join(root, "spool[12]")
	require.NoError(t, os.MkdirAll(configured, 0o750))
	mine := filepath.Join(configured, "elastickv-snapshot-offload-mine.fsm")
	require.NoError(t, os.WriteFile(mine, []byte("mine"), 0o600))

	// Directories the pattern would have matched instead. Their files must be
	// untouched: they belong to someone else.
	var bystanders []string
	for _, name := range []string{"spool1", "spool2"} {
		dir := filepath.Join(root, name)
		require.NoError(t, os.MkdirAll(dir, 0o750))
		f := filepath.Join(dir, "elastickv-snapshot-offload-theirs.fsm")
		require.NoError(t, os.WriteFile(f, []byte("theirs"), 0o600))
		bystanders = append(bystanders, f)
	}

	removed, err := CleanStaleSpoolFiles(configured, time.Now().Add(time.Minute))
	require.NoError(t, err)
	require.Equal(t, []string{mine}, removed,
		"only the configured directory's own spool file may be removed")

	require.NoFileExists(t, mine)
	for _, f := range bystanders {
		require.FileExists(t, f,
			"a directory that merely MATCHES the configured name is not the configured directory")
	}
}
