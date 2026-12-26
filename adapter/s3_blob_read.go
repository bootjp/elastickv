package adapter

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"math"

	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Keep the snapshot and its retention pin together until the caller
// closes the request. The timestamp alone cannot authorize a read.
func (s *S3Server) beginS3BlobRead(ctx context.Context, label string) (*kv.ReadRequest, kv.ReadSnapshot, error) {
	if parent, ok := kv.ReadRequestFromContext(ctx); ok && !parent.MatchesStore(s.store) {
		return nil, kv.ReadSnapshot{}, kv.ErrReadSnapshotScope
	}
	request := s.newReadRequest(ctx)
	snapshot, err := request.Latest(request.Context(), label)
	if err != nil {
		request.Close()
		return nil, kv.ReadSnapshot{}, errors.WithStack(err)
	}
	return request, snapshot, nil
}

func (s *S3Server) s3BlobGet(ctx context.Context, snapshot kv.ReadSnapshot, key []byte) ([]byte, error) {
	request, ok := kv.ReadRequestFromContext(ctx)
	if !ok || !request.MatchesStore(s.store) {
		return nil, kv.ErrReadSnapshotScope
	}
	return wrappedReadResult(request.Get(ctx, snapshot, key))
}

func (s *S3Server) ensureS3ObjectRangeLocal(
	ctx context.Context,
	bucket string,
	generation uint64,
	objectKey string,
	manifest *s3ObjectManifest,
	readTS uint64,
	offset int64,
	length int64,
) error {
	remaining := length
	position := int64(0)
	for _, part := range manifest.Parts {
		for chunkIndex, chunkSize := range part.ChunkSizes {
			chunkEnd := position + int64(chunkSize) //nolint:gosec // Chunk size is bounded by s3ChunkSize.
			if remaining > 0 && chunkEnd > offset {
				index, err := uint64FromInt(chunkIndex)
				if err != nil {
					return err
				}
				if _, err := s.readS3ObjectChunk(ctx, bucket, generation, objectKey, manifest.UploadID, part, index, chunkSize, readTS); err != nil {
					return err
				}
				consumedStart := position
				if consumedStart < offset {
					consumedStart = offset
				}
				consumed := chunkEnd - consumedStart
				if consumed > remaining {
					consumed = remaining
				}
				remaining -= consumed
			}
			position = chunkEnd
			if remaining <= 0 {
				return nil
			}
		}
	}
	return nil
}

func (s *S3Server) readS3ObjectChunk(
	ctx context.Context,
	bucket string,
	generation uint64,
	objectKey string,
	uploadID string,
	part s3ObjectPart,
	chunkIndex uint64,
	expectedSize uint64,
	readTS uint64,
) ([]byte, error) {
	if !part.Offloaded {
		return s.readLegacyS3ObjectChunk(ctx, bucket, generation, objectKey, uploadID, part, chunkIndex, readTS)
	}
	refKey := s3keys.VersionedChunkRefKey(
		bucket, generation, objectKey, uploadID, part.PartNo, chunkIndex, part.ChunkRefVersion,
	)
	ref, refCommitTS, err := s.loadS3ChunkRef(
		ctx, bucket, generation, objectKey, uploadID,
		part.PartNo, chunkIndex, part.ChunkRefVersion, expectedSize, readTS,
	)
	if err != nil {
		return nil, err
	}
	payload, found, err := s.localS3ChunkBlob(ctx, refKey, ref.ContentSHA256)
	if err != nil || found {
		return payload, err
	}
	return s.fetchAndStoreS3ChunkBlob(ctx, refKey, ref, refCommitTS)
}

func (s *S3Server) readLegacyS3ObjectChunk(
	ctx context.Context,
	bucket string,
	generation uint64,
	objectKey string,
	uploadID string,
	part s3ObjectPart,
	chunkIndex uint64,
	readTS uint64,
) ([]byte, error) {
	key := s3keys.VersionedBlobKey(bucket, generation, objectKey, uploadID, part.PartNo, chunkIndex, part.PartVersion)
	payload, err := manifestVersionGetAt(ctx, s.store, key, readTS)
	return payload, errors.WithStack(err)
}

func (s *S3Server) loadS3ChunkRef(
	ctx context.Context,
	bucket string,
	generation uint64,
	objectKey string,
	uploadID string,
	partNo uint64,
	chunkIndex uint64,
	chunkRefVersion uint64,
	expectedSize uint64,
	readTS uint64,
) (s3keys.ChunkRefValue, uint64, error) {
	refKey := s3keys.VersionedChunkRefKey(bucket, generation, objectKey, uploadID, partNo, chunkIndex, chunkRefVersion)
	rawRef, err := manifestVersionGetAt(ctx, s.store, refKey, readTS)
	if err != nil {
		return s3keys.ChunkRefValue{}, 0, errors.Wrap(err, "read s3 chunkref")
	}
	ref, ok := s3keys.DecodeChunkRefValue(rawRef)
	if !ok {
		return s3keys.ChunkRefValue{}, 0, errors.New("decode s3 chunkref: invalid value")
	}
	if ref.Size != expectedSize {
		s.observeS3ChunkBlobMismatch()
		return s3keys.ChunkRefValue{}, 0, errors.WithStack(errors.Newf(
			"s3 chunkref size %d does not match manifest size %d",
			ref.Size,
			expectedSize,
		))
	}
	refCommitTS, exists, err := s.store.LatestCommitTS(ctx, refKey)
	if err != nil {
		return s3keys.ChunkRefValue{}, 0, errors.Wrap(err, "read s3 chunkref commit timestamp")
	}
	if !exists || refCommitTS == 0 {
		return s3keys.ChunkRefValue{}, 0, errors.New("s3 chunkref commit timestamp is unavailable")
	}
	return ref, refCommitTS, nil
}

func (s *S3Server) fetchAndStoreS3ChunkBlob(
	ctx context.Context,
	refKey []byte,
	ref s3keys.ChunkRefValue,
	refCommitTS uint64,
) ([]byte, error) {
	payload, err := s.fetchS3ChunkBlob(ctx, refKey, ref)
	if err != nil {
		return nil, err
	}
	if uint64(len(payload)) != ref.Size { //nolint:gosec // len is bounded by s3ChunkSize.
		s.observeS3ChunkBlobMismatch()
		return nil, errors.New("fetched s3 chunkblob size does not match chunkref")
	}
	if err := s.storeFetchedS3ChunkBlob(ctx, refKey, ref.ContentSHA256, payload, refCommitTS); err != nil {
		return nil, err
	}
	return payload, nil
}

func (s *S3Server) localS3ChunkBlob(ctx context.Context, routeKey []byte, digest [s3ChunkBlobSHA256Bytes]byte) ([]byte, bool, error) {
	if s == nil || s.blobLocalStores == nil {
		return nil, false, s3BlobUnavailable("s3 chunkblob local store is not configured")
	}
	key := s3keys.ChunkBlobKey(digest)
	localStore, ok := s.blobLocalStores.LocalStoreForKey(routeKey)
	if !ok || localStore == nil {
		return nil, false, s3BlobUnavailable("s3 chunkblob local store is unavailable")
	}
	payload, err := historicalGetAt(ctx, localStore, key, math.MaxUint64)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, errors.WithStack(err)
	}
	actual := sha256.Sum256(payload)
	if !bytes.Equal(actual[:], digest[:]) {
		s.observeS3ChunkBlobMismatch()
		return nil, false, nil
	}
	return payload, true, nil
}

func (s *S3Server) localS3ChunkBlobExists(ctx context.Context, routeKey []byte, digest [s3ChunkBlobSHA256Bytes]byte) (bool, error) {
	_, exists, err := s.localS3ChunkBlob(ctx, routeKey, digest)
	return exists, err
}

func (s *S3Server) fetchS3ChunkBlob(ctx context.Context, routeKey []byte, ref s3keys.ChunkRefValue) ([]byte, error) {
	if s == nil || s.blobCluster == nil {
		return nil, s3BlobUnavailable("s3 chunkblob peer client is not configured")
	}
	currentReplicas, discoveryErr := s.blobCluster.ReplicasForChunk(ctx, routeKey)
	writeReplicas := writeTimeS3BlobReplicas(ref.ReplicaPeers)
	if discoveryErr != nil && len(writeReplicas) == 0 {
		return nil, errors.Wrap(discoveryErr, "resolve s3 chunkblob fetch replicas")
	}
	peers := orderedS3BlobPeers(writeReplicas, currentReplicas, s.blobCluster.SelfNodeID(), ref.SourcePeer)
	payload, err := s.fetchS3ChunkBlobFromPeers(ctx, peers, ref.ContentSHA256)
	if err == nil {
		return payload, nil
	}
	if s.blobOffloadObserver != nil {
		s.blobOffloadObserver.ObserveS3ChunkBlobUnrecoverable()
	}
	return nil, err
}

func writeTimeS3BlobReplicas(peers []s3keys.ChunkRefPeer) []S3BlobReplica {
	replicas := make([]S3BlobReplica, 0, len(peers))
	for _, peer := range peers {
		if peer.NodeID == "" || peer.Address == "" {
			continue
		}
		replicas = append(replicas, S3BlobReplica{NodeID: peer.NodeID, Address: peer.Address})
	}
	return replicas
}

func orderedS3BlobPeers(writeReplicas []S3BlobReplica, currentReplicas []S3BlobReplica, selfNodeID, sourcePeer string) []S3BlobReplica {
	peers := make([]S3BlobReplica, 0, len(writeReplicas)+len(currentReplicas))
	sources := make([]S3BlobReplica, 0)
	seen := make(map[string]struct{}, len(writeReplicas)+len(currentReplicas))
	for _, replica := range currentReplicas {
		if replica.NodeID == sourcePeer {
			sources = appendUniqueS3BlobPeer(sources, seen, replica, selfNodeID)
		}
	}
	for _, replica := range writeReplicas {
		if replica.NodeID == sourcePeer {
			sources = appendUniqueS3BlobPeer(sources, seen, replica, selfNodeID)
		}
	}
	for _, replica := range writeReplicas {
		if replica.NodeID != sourcePeer {
			peers = appendUniqueS3BlobPeer(peers, seen, replica, selfNodeID)
		}
	}
	for _, replica := range currentReplicas {
		if replica.NodeID != sourcePeer {
			peers = appendUniqueS3BlobPeer(peers, seen, replica, selfNodeID)
		}
	}
	shuffleS3BlobPeers(peers)
	return append(sources, peers...)
}

// shuffleS3BlobPeers permutes peers in place (Fisher-Yates) so fetch load
// spreads across replicas. Randomness comes from crypto/rand; the modulo
// bias is negligible for replica-sized lists and irrelevant to load
// spreading.
//
// Swap indices are peeled off one random 64-bit word in mixed radix, and a
// new word is drawn only once the remaining range is smaller than the next
// modulus. Lists of up to 20 peers (20! < 2^64) take a single 8-byte read,
// which is the cheapest rand.Read size.
func shuffleS3BlobPeers(peers []S3BlobReplica) {
	var buf [8]byte
	var r, capacity uint64
	for i := len(peers) - 1; i > 0; i-- {
		m := uint64(i + 1)
		if capacity < m {
			_, _ = rand.Read(buf[:])
			r = binary.LittleEndian.Uint64(buf[:])
			capacity = math.MaxUint64
		}
		j := r % m
		r /= m
		capacity /= m
		peers[i], peers[j] = peers[j], peers[i]
	}
}

func appendUniqueS3BlobPeer(dst []S3BlobReplica, seen map[string]struct{}, replica S3BlobReplica, selfNodeID string) []S3BlobReplica {
	if replica.NodeID == selfNodeID || replica.NodeID == "" || replica.Address == "" {
		return dst
	}
	identity := replica.NodeID + "\x00" + replica.Address
	if _, duplicate := seen[identity]; duplicate {
		return dst
	}
	seen[identity] = struct{}{}
	return append(dst, replica)
}

func (s *S3Server) fetchS3ChunkBlobFromPeers(
	ctx context.Context,
	peers []S3BlobReplica,
	digest [s3ChunkBlobSHA256Bytes]byte,
) ([]byte, error) {
	for _, peer := range peers {
		payload, fetchErr := s.blobCluster.FetchChunkBlob(ctx, peer, digest)
		if fetchErr == nil {
			return payload, nil
		}
		if status.Code(fetchErr) == codes.InvalidArgument {
			s.observeS3ChunkBlobMismatch()
		}
		if ctx.Err() != nil {
			return nil, errors.WithStack(ctx.Err())
		}
	}
	return nil, errors.New("s3 chunkblob is unavailable on every replica")
}

func (s *S3Server) storeFetchedS3ChunkBlob(ctx context.Context, routeKey []byte, digest [s3ChunkBlobSHA256Bytes]byte, payload []byte, commitTS uint64) error {
	localStore, ok := s.blobLocalStores.LocalStoreForKey(routeKey)
	if !ok || localStore == nil {
		return s3BlobUnavailable("s3 chunkblob local store is unavailable")
	}
	if commitTS == 0 {
		return s3BlobUnavailable("s3 chunkblob repair commit timestamp is unavailable")
	}
	server := NewS3BlobFetchServer(
		localStore,
		s.blobOffloadObserver,
		WithS3BlobFetchClock(s.clock()),
		WithS3BlobFetchPushBlocked(s.blobPushBlocked),
	)
	return server.repairChunkBlob(ctx, digest, payload, commitTS)
}

func (s *S3Server) observeS3ChunkBlobMismatch() {
	if s != nil && s.blobOffloadObserver != nil {
		s.blobOffloadObserver.ObserveS3ChunkBlobSHAMismatch()
	}
}

func s3ManifestHasOffloadedParts(manifest *s3ObjectManifest) bool {
	if manifest == nil {
		return false
	}
	for _, part := range manifest.Parts {
		if part.Offloaded {
			return true
		}
	}
	return false
}

func s3ManifestDataMode(manifest *s3ObjectManifest) string {
	if manifest == nil {
		return s3BlobOffloadModeUnknown
	}
	var modes uint8
	for _, part := range manifest.Parts {
		modes |= s3PartModeFlag(part)
	}
	return s3BlobModeLabel(modes, s3BlobOffloadModeLegacy)
}

func s3ManifestRangeDataMode(manifest *s3ObjectManifest, offset, length int64) string {
	if manifest == nil || length < 0 {
		return s3BlobOffloadModeUnknown
	}
	if length == 0 {
		return s3ManifestDataMode(manifest)
	}
	var modes uint8
	position := int64(0)
	for _, part := range manifest.Parts {
		for _, size := range part.ChunkSizes {
			end := position + int64(size) //nolint:gosec // Chunk size is bounded by s3ChunkSize.
			if end > offset && position < offset+length {
				modes |= s3PartModeFlag(part)
			}
			position = end
		}
	}
	return s3BlobModeLabel(modes, s3BlobOffloadModeUnknown)
}

const (
	s3LegacyModeFlag uint8 = 1 << iota
	s3OffloadModeFlag
)

func s3PartModeFlag(part s3ObjectPart) uint8 {
	if part.Offloaded {
		return s3OffloadModeFlag
	}
	return s3LegacyModeFlag
}

func s3BlobModeLabel(modes uint8, empty string) string {
	switch modes {
	case s3LegacyModeFlag:
		return s3BlobOffloadModeLegacy
	case s3OffloadModeFlag:
		return s3BlobOffloadModeOffload
	case s3LegacyModeFlag | s3OffloadModeFlag:
		return s3BlobOffloadModeMixed
	default:
		return empty
	}
}
