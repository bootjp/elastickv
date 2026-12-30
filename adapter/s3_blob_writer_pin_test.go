package adapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

const pinTestBucket = "pin-test"

type pendingBlobPut struct {
	server *S3Server
	input  *s3PutObjectInput
	state  *s3PutObjectState
	upload s3ChunkUploadResult
}

func startPinnedBlobPut(t *testing.T, h *s3OCCReproHarness, key string, payload []byte) pendingBlobPut {
	t.Helper()
	input := &s3PutObjectInput{body: bytes.NewReader(payload), contentLength: int64(len(payload))}
	state, err := h.server.prepareS3PutObject(t.Context(), input, pinTestBucket, key)
	require.NoError(t, err)
	t.Cleanup(state.request.Close)
	upload, bodyErr, err := h.server.uploadS3ObjectData(t.Context(), input, state, pinTestBucket, key, true)
	require.NoError(t, err)
	require.Nil(t, bodyErr)
	require.True(t, upload.Offloaded)
	return pendingBlobPut{server: h.server, input: input, state: state, upload: upload}
}

func (p pendingBlobPut) publish(t *testing.T) error {
	t.Helper()
	_, err := p.server.commitS3PutObject(t.Context(), p.input, p.state, p.upload, pinTestBucket)
	return err
}

func blobPinRows(t *testing.T, h *s3OCCReproHarness) []*store.KVPair {
	t.Helper()
	start := []byte(s3keys.ChunkBlobPinPrefix)
	rows, err := h.st.ScanAt(t.Context(), start, prefixScanEnd(start), s3MetaBatchOps+10, ^uint64(0))
	require.NoError(t, err)
	return rows
}

func TestS3BlobWriterPinAcrossLastDereference(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/"+pinTestBucket, "").Code)
	payload := []byte("two objects share this payload")
	sha := sha256.Sum256(payload)
	ref, err := s3keys.EncodeChunkRefValue(s3keys.ChunkRefValue{ContentSHA256: sha, Size: uint64(len(payload))})
	require.NoError(t, err)
	old := s3keys.ChunkRefKey(pinTestBucket, 1, "old", "old-upload", 1, 0)
	dispatchS3ChunkRefAccountingTest(t, h, &kv.Elem[kv.OP]{Op: kv.Put, Key: old, Value: ref})
	pending := startPinnedBlobPut(t, h, "new", payload)
	local, err := store.NewChunkBlobLocalStore(h.st)
	require.NoError(t, err)
	written, ok, err := local.ChunkBlobWrittenAt(t.Context(), sha)
	require.NoError(t, err)
	require.True(t, ok)
	queued := dispatchS3ChunkRefAccountingTest(t, h, &kv.Elem[kv.OP]{Op: kv.Del, Key: old})
	require.Less(t, written, queued)
	require.Zero(t, readS3ChunkRefRCTest(t, h, sha).Count)

	// Advance the GC eligibility clock while this writer remains live.
	sweep, err := s3keys.NewChunkBlobSweeper(s3keys.ChunkBlobSweeperOptions{
		Store: h.server, Local: local, GracePeriod: time.Millisecond, NowTS: func() uint64 { return queued + (10 << 16) },
	})
	require.NoError(t, err)
	require.NoError(t, sweep.SweepOnce(t.Context()))
	queuedStill, err := h.server.GCQueueEntryExists(t.Context(), sha)
	require.NoError(t, err)
	require.True(t, queuedStill, "the in-flight writer must retain the queue entry")
	got, err := h.st.GetAt(t.Context(), s3keys.ChunkBlobKey(sha), ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, payload, got)
	require.NoError(t, pending.publish(t))
	require.Empty(t, blobPinRows(t, h))
	require.Equal(t, uint64(1), readS3ChunkRefRCTest(t, h, sha).Count)
}

func TestS3BlobWriterPinBlocksReplicaOrphanScan(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/"+pinTestBucket, "").Code)
	payload := []byte("awaiting a reference")
	sha := sha256.Sum256(payload)
	pending := startPinnedBlobPut(t, h, "new", payload)
	peer := store.NewMVCCStore()
	defer peer.Close()
	local, err := store.NewChunkBlobLocalStore(peer)
	require.NoError(t, err)
	require.NoError(t, peer.PutAt(t.Context(), s3keys.ChunkBlobKey(sha), payload, 1, 0))
	now := uint64(10 << 16)
	scan, err := s3keys.NewChunkBlobOrphanScanner(s3keys.ChunkBlobOrphanScannerOptions{
		Store: h.server, Local: local, NowTS: func() uint64 { return now }, GracePeriod: time.Millisecond, Interval: time.Millisecond,
	})
	require.NoError(t, err)
	require.NoError(t, scan.ScanOnce(t.Context()))
	now += 10 << 16
	require.NoError(t, scan.ScanOnce(t.Context()))
	got, err := peer.GetAt(t.Context(), s3keys.ChunkBlobKey(sha), ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, payload, got)
	require.NoError(t, pending.publish(t))
	require.Empty(t, blobPinRows(t, h))
}

func TestS3BlobWriterPinExpiryFencesDelayedPublication(t *testing.T) {
	for _, when := range []string{"before-read", "after-read"} {
		t.Run(when, func(t *testing.T) {
			h := newS3OCCReproModeHarness(t, false, true)
			require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/"+pinTestBucket, "").Code)
			payload := []byte("delayed")
			sha := sha256.Sum256(payload)
			pending := startPinnedBlobPut(t, h, "delayed", payload)
			require.Len(t, pending.upload.writerPins, 1)
			require.NoError(t, h.server.ExpireChunkBlobWriterPins(t.Context()))
			require.Len(t, blobPinRows(t, h), 1)
			// Only advance the lease clock. With no more writes the
			// committed watermark stays at the registration timestamp.
			pin := pending.upload.writerPins[0]
			h.server.clock().SetPhysicalCeiling(time.Now().Add(2 * s3keys.DefaultChunkBlobGCGracePeriod).UnixMilli())
			require.Equal(t, pin.stamp, h.st.LastCommitTS())
			if when == "after-read" {
				park := h.reads.addPark("writer ticket read", func(key []byte) bool { return bytes.Equal(key, pin.key) })
				defer park.releaseNow()
				done := make(chan error, 1)
				h.handlers.Add(1)
				go func() {
					defer h.handlers.Done()
					done <- pending.publish(t)
				}()
				h.waitParked(park)
				require.NoError(t, h.server.ExpireChunkBlobWriterPins(t.Context()))
				park.releaseNow()
				select {
				case err := <-done:
					require.ErrorIs(t, err, store.ErrWriteConflict)
				case <-time.After(s3OCCReproWaitTimeout):
					t.Fatal("publication did not return")
				}
			} else {
				require.NoError(t, h.server.ExpireChunkBlobWriterPins(t.Context()))
				require.ErrorIs(t, pending.publish(t), store.ErrWriteConflict)
			}
			require.Empty(t, blobPinRows(t, h))
			for _, key := range [][]byte{pending.state.headKey, pending.upload.ChunkRefElems[0].Key, s3keys.ChunkRefRCKey(sha)} {
				_, err := h.st.GetAt(t.Context(), key, ^uint64(0))
				require.ErrorIs(t, err, store.ErrKeyNotFound)
			}
		})
	}
}

func TestS3BlobWriterPinOverlappingWriters(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/"+pinTestBucket, "").Code)
	body := []byte("identical")
	first := startPinnedBlobPut(t, h, "one", body)
	second := startPinnedBlobPut(t, h, "two", body)
	require.Len(t, blobPinRows(t, h), 2)
	require.NoError(t, first.publish(t))
	rows := blobPinRows(t, h)
	require.Len(t, rows, 1)
	require.Equal(t, second.upload.writerPins[0].key, rows[0].Key)
	require.NoError(t, second.publish(t))
	require.Empty(t, blobPinRows(t, h))
	require.EqualValues(t, 2, readS3ChunkRefRCTest(t, h, sha256.Sum256(body)).Count)
}

func TestS3BlobWriterPinRevalidatesPriorManifest(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/"+pinTestBucket, "").Code)
	pending := startPinnedBlobPut(t, h, "same", []byte("loser"))
	path := "/" + pinTestBucket + "/same"
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, path, "winner").Code)
	attempted, err := h.server.commitS3PutObject(t.Context(), pending.input, pending.state, pending.upload, pinTestBucket)
	require.ErrorIs(t, err, store.ErrWriteConflict)
	require.False(t, attempted)
	rec := httptest.NewRecorder()
	writeS3PutObjectCommitError(rec, err, attempted, pinTestBucket, "same")
	require.Equal(t, http.StatusConflict, rec.Code)
	require.Contains(t, rec.Body.String(), "<Code>OperationAborted</Code>")
	require.Equal(t, "winner", h.do(http.MethodGet, path, "").Body.String())
}

func TestS3BlobWriterPinRequiresPublicationSnapshot(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	s := h.server
	pin, err := s.registerS3BlobWriter(t.Context(), sha256.Sum256([]byte("only the owning read may publish")))
	require.NoError(t, err)
	owner, snapshot, err := s.beginS3BlobRead(t.Context(), "owner")
	require.NoError(t, err)
	defer owner.Close()
	other, second, err := s.beginS3BlobRead(t.Context(), "same watermark")
	require.NoError(t, err)
	defer other.Close()
	require.Equal(t, snapshot.Timestamp(), second.Timestamp())

	publish := func(ctx context.Context, start uint64) error {
		req := &kv.OperationGroup[kv.OP]{IsTxn: true, StartTS: start, CommitTS: start + 1}
		return s.dispatchS3ReferenceMutation(ctx, req, []s3BlobWriterPin{pin}, snapshot)
	}
	require.ErrorIs(t, publish(other.Context(), snapshot.Timestamp()), kv.ErrReadSnapshotScope)
	require.ErrorIs(t, publish(owner.Context(), snapshot.Timestamp()+1), kv.ErrReadSnapshotScope)
	owner.Close()
	require.ErrorIs(t, publish(owner.Context(), snapshot.Timestamp()), kv.ErrReadRequestClosed)
	require.Len(t, blobPinRows(t, h), 1)

	foreign := store.NewMVCCStore()
	defer foreign.Close()
	request := kv.NewReadRequest(t.Context(), nil, foreign, nil)
	defer request.Close()
	_, _, err = s.beginS3BlobRead(request.Context(), "foreign")
	require.ErrorIs(t, err, kv.ErrReadSnapshotScope)
}

func TestS3BlobWriterPinExpiryWithoutPayload(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	var elems []*kv.Elem[kv.OP]
	for i := range s3MetaBatchOps + 1 {
		var nonce [s3keys.ChunkBlobPinNonceSize]byte
		nonce[0] = byte(i)
		key := s3keys.ChunkBlobPinKey(sha256.Sum256(nonce[:]), nonce)
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Put, Key: key, Value: binary.BigEndian.AppendUint64(nil, 1)})
	}
	dispatchS3ChunkRefAccountingTest(t, h, elems...)
	live, err := h.server.registerS3BlobWriter(t.Context(), sha256.Sum256([]byte("still writing")))
	require.NoError(t, err)
	require.Len(t, blobPinRows(t, h), s3MetaBatchOps+2)
	local, err := store.NewChunkBlobLocalStore(h.st)
	require.NoError(t, err)
	sweepers, _, err := h.server.buildBlobGCWorkers([]store.ChunkBlobLocalStore{local}, h.server.clock().Next)
	require.NoError(t, err)
	require.NotEmpty(t, sweepers)
	require.NoError(t, sweepers[0].SweepOnce(t.Context()))
	rows := blobPinRows(t, h)
	require.Len(t, rows, 1)
	require.Equal(t, live.key, rows[0].Key)
}

type rejectBlobPinRegistration struct {
	*s3OCCReproCoordinator
}

func (c rejectBlobPinRegistration) Dispatch(ctx context.Context, req *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	for _, elem := range req.Elems {
		if elem.Op == kv.Put && s3keys.ValidChunkBlobPinKey(elem.Key) {
			return nil, store.ErrWriteConflict
		}
	}
	return c.s3OCCReproCoordinator.Dispatch(ctx, req)
}

func TestS3BlobWriterPinRegistrationFailureStopsWrites(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/"+pinTestBucket, "").Code)
	h.server.coordinator = rejectBlobPinRegistration{h.coord}
	result := h.do(http.MethodPut, "/"+pinTestBucket+"/object", "no ticket")
	require.Equal(t, http.StatusServiceUnavailable, result.Code, result.Body.String())
	require.Contains(t, result.Body.String(), "<Code>SlowDown</Code>")
	cluster, ok := h.server.blobCluster.(*fakeS3BlobCluster)
	require.True(t, ok)
	data := []byte("no ticket")
	key := s3keys.ChunkRefKey(pinTestBucket, 1, "object", "upload", 1, 0)
	_, _, err := h.server.persistPinnedS3Chunk(t.Context(), key, data)
	require.ErrorIs(t, err, store.ErrWriteConflict)
	require.Empty(t, blobPinRows(t, h))
	require.Zero(t, cluster.pushCount())
	_, err = h.st.GetAt(t.Context(), s3keys.ChunkBlobKey(sha256.Sum256(data)), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func TestS3BlobWriterPinStagedBatch(t *testing.T) {
	h := newS3OCCReproModeHarness(t, true, true)
	key := func(n uint64) []byte { return s3keys.ChunkRefKey(pinTestBucket, 1, "object", "u", 1, n) }
	u := &s3ChunkUploader{
		server: h.server, ctx: t.Context(), etagHasher: sha256.New(),
		cfg: s3ChunkUploadConfig{offloaded: true, chunkRefKey: key},
	}
	payload := []byte("repeated")
	for range 2 {
		require.NoError(t, u.appendChunk(payload, func() {}))
	}
	require.Len(t, blobPinRows(t, h), 2)
	require.NoError(t, u.flushBatch())
	require.Empty(t, u.pendingPins)
	require.Empty(t, blobPinRows(t, h))
	require.EqualValues(t, 2, readS3ChunkRefRCTest(t, h, sha256.Sum256(payload)).Count)
	for i := range uint64(2) {
		_, err := h.st.GetAt(t.Context(), key(i), ^uint64(0))
		require.NoError(t, err)
	}
}

func TestS3BlobWriterPinRecreatedBucket(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	path := "/" + pinTestBucket
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, path, "").Code)
	pending := startPinnedBlobPut(t, h, "object", []byte("old generation"))
	require.Equal(t, http.StatusNoContent, h.do(http.MethodDelete, path, "").Code)
	h.waitCleanups()
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, path, "").Code)
	require.ErrorIs(t, pending.publish(t), store.ErrWriteConflict)
	require.Equal(t, http.StatusNotFound, h.do(http.MethodGet, path+"/object", "").Code)
}

func TestS3BlobWriterPinMultipartAbort(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	u := h.startUpload(pinTestBucket)
	park := h.reads.addPark("before part publication", s3keys.ValidChunkBlobPinKey)
	defer park.releaseNow()
	done := h.goHandle(func() *httptest.ResponseRecorder { return h.uploadPart1(u, "aborted") })
	h.waitParked(park)
	require.Len(t, blobPinRows(t, h), 1)
	require.Equal(t, http.StatusNoContent, h.do(http.MethodDelete, u.objectPath()+"?uploadId="+u.uploadID, "").Code)
	park.releaseNow()
	result := h.waitDone(done)
	require.Equal(t, http.StatusServiceUnavailable, result.Code, result.Body.String())
	require.Contains(t, result.Body.String(), "<Code>SlowDown</Code>")
	h.waitCleanups()
	_, ok := h.part1Descriptor(u)
	require.False(t, ok)
	_, err := h.st.GetAt(t.Context(), s3keys.ChunkRefRCKey(sha256.Sum256([]byte("aborted"))), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}

func TestS3BlobWriterPinAbandonedAfterQueueing(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/"+pinTestBucket, "").Code)
	body := []byte("reused after queueing")
	sha := sha256.Sum256(body)
	ref, err := s3keys.EncodeChunkRefValue(s3keys.ChunkRefValue{ContentSHA256: sha, Size: uint64(len(body))})
	require.NoError(t, err)
	old := s3keys.ChunkRefKey(pinTestBucket, 1, "old", "old-upload", 1, 0)
	dispatchS3ChunkRefAccountingTest(t, h, &kv.Elem[kv.OP]{Op: kv.Put, Key: old, Value: ref})
	queued := dispatchS3ChunkRefAccountingTest(t, h, &kv.Elem[kv.OP]{Op: kv.Del, Key: old})
	require.Zero(t, readS3ChunkRefRCTest(t, h, sha).Count)
	// Separate the two grace windows so the old queue entry is
	// eligible while the re-anchored payload is still too young.
	queuedAt := time.UnixMilli(int64(queued >> kv.HLCLogicalBits))
	h.server.clock().SetPhysicalCeiling(queuedAt.Add(2 * s3keys.DefaultChunkBlobGCGracePeriod).UnixMilli())
	// Both writers crash with a newer local payload but no new count.
	// The next pass must handle both in one page without a fresh write.
	for _, name := range []string{"first", "second"} {
		startPinnedBlobPut(t, h, name, body)
	}
	h.server.clock().SetPhysicalCeiling(queuedAt.Add(4 * s3keys.DefaultChunkBlobGCGracePeriod).UnixMilli())
	local, err := store.NewChunkBlobLocalStore(h.st)
	require.NoError(t, err)
	written, found, err := local.ChunkBlobWrittenAt(t.Context(), sha)
	require.NoError(t, err)
	require.True(t, found)
	require.Greater(t, written, queued)
	require.NoError(t, h.server.ExpireChunkBlobWriterPins(t.Context()))
	require.Empty(t, blobPinRows(t, h))
	rc := readS3ChunkRefRCTest(t, h, sha)
	require.Zero(t, rc.Count)
	require.Equal(t, queued, rc.QueuedAtTS, "expiry must not rewrite RC using a potentially stale shard read")
	now := written
	boundary := s3keys.ChunkBlobGCGraceBoundary(now, s3keys.DefaultChunkBlobGCGracePeriod)
	require.Less(t, queued, boundary, "the queue entry itself must already be eligible")
	require.LessOrEqual(t, boundary, written)
	sweepers, _, err := h.server.buildBlobGCWorkers([]store.ChunkBlobLocalStore{local}, func() uint64 { return now })
	require.NoError(t, err)
	sweep := sweepers[0]
	require.NoError(t, sweep.SweepOnce(t.Context()))
	_, found, err = local.ChunkBlobWrittenAt(t.Context(), sha)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, queued, readS3ChunkRefRCTest(t, h, sha).QueuedAtTS)
	now = h.server.clock().Next()
	require.Greater(t, s3keys.ChunkBlobGCGraceBoundary(now, s3keys.DefaultChunkBlobGCGracePeriod), written)
	require.NoError(t, sweep.SweepOnce(t.Context()))
	_, found, err = local.ChunkBlobWrittenAt(t.Context(), sha)
	require.NoError(t, err)
	require.False(t, found)
}

func TestS3BlobWriterPinMalformedRecord(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value []byte
	}{
		{name: "short", value: []byte("bad")},
		{name: "zero-stamp", value: make([]byte, s3BlobPinStampBytes)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newS3OCCReproModeHarness(t, false, true)
			require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/"+pinTestBucket, "").Code)
			payload := []byte("uncertain")
			pending := startPinnedBlobPut(t, h, "object", payload)
			key := pending.upload.writerPins[0].key
			dispatchS3ChunkRefAccountingTest(t, h, &kv.Elem[kv.OP]{Op: kv.Put, Key: key, Value: tc.value})
			require.ErrorIs(t, h.server.ExpireChunkBlobWriterPins(t.Context()), errMalformedS3BlobPin)
			require.ErrorContains(t, pending.publish(t), "writer pin changed")
			ref, err := h.server.ReadOrphanReference(t.Context(), sha256.Sum256(payload))
			require.NoError(t, err)
			require.True(t, ref.Pinned)
			require.False(t, ref.Found)
			rows := blobPinRows(t, h)
			require.Len(t, rows, 1)
			require.Equal(t, key, rows[0].Key)
			require.Equal(t, tc.value, rows[0].Value)
		})
	}
}

// Exercise the read-only rollback check through the gRPC read path. A
// successful expiration pass alone does not mean all tickets are gone.
func TestS3BlobWriterPinRollbackScan(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	raw := NewGRPCServer(h.reads.MVCCStore, h.coord)
	start := []byte(s3keys.ChunkBlobPinPrefix)
	check := func(count int, more bool) {
		t.Helper()
		page, err := raw.RawScanAt(t.Context(), &pb.RawScanAtRequest{
			StartKey: start, EndKey: prefixScanEnd(start), Limit: 1, KeysOnly: true,
		})
		require.NoError(t, err)
		require.Len(t, page.Kv, count)
		require.NotNil(t, page.HasNext)
		require.Equal(t, more, page.GetHasNext())
		for _, row := range page.Kv {
			require.True(t, bytes.HasPrefix(row.Key, start))
			require.Empty(t, row.Value)
		}
	}

	check(0, false)
	for _, name := range []string{"a", "b"} {
		_, err := h.server.registerS3BlobWriter(t.Context(), sha256.Sum256([]byte(name)))
		require.NoError(t, err)
	}
	require.NoError(t, h.server.ExpireChunkBlobWriterPins(t.Context()))
	check(1, true)
	h.server.clock().SetPhysicalCeiling(time.Now().Add(2 * s3keys.DefaultChunkBlobGCGracePeriod).UnixMilli())
	require.NoError(t, h.server.ExpireChunkBlobWriterPins(t.Context()))
	check(0, false)

	// Even an unparseable row must prevent a clean handoff.
	dispatchS3ChunkRefAccountingTest(t, h, &kv.Elem[kv.OP]{Op: kv.Put, Key: []byte(s3keys.ChunkBlobPinPrefix + "malformed"), Value: []byte("bad")})
	require.ErrorIs(t, h.server.ExpireChunkBlobWriterPins(t.Context()), errMalformedS3BlobPin)
	check(1, false)
}

func TestS3BlobWriterPinExpiryBoundary(t *testing.T) {
	t.Parallel()
	key := s3keys.ChunkBlobPinKey(sha256.Sum256([]byte("at boundary")), [s3keys.ChunkBlobPinNonceSize]byte{})
	rows := []*store.KVPair{{Key: key, Value: binary.BigEndian.AppendUint64(nil, 41)}}
	req, err := expiredS3BlobPins(rows, 41)
	require.NoError(t, err)
	require.Empty(t, req.Elems)
	req, err = expiredS3BlobPins(rows, 42)
	require.NoError(t, err)
	require.Len(t, req.Elems, 1)
	require.Equal(t, kv.Del, req.Elems[0].Op)
	require.Equal(t, [][]byte{key}, req.ReadKeys)
}

// The scan observes publication on a shard which catches up to the
// already-issued global read timestamp. The same snapshot now exposes
// the committed RC in place of the writer's ticket.
type publishAtPinScan struct {
	store.MVCCStore
	sha  [32]byte
	seen bool
}

func (s *publishAtPinScan) ScanAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	if bytes.Equal(start, s3keys.ChunkBlobPinScanPrefix(s.sha)) {
		s.seen = true
		return nil, nil
	}
	return s.MVCCStore.ScanAt(ctx, start, end, limit, ts)
}

func (s *publishAtPinScan) GetAt(ctx context.Context, key []byte, ts uint64) ([]byte, error) {
	if s.seen && bytes.Equal(key, s3keys.ChunkRefRCKey(s.sha)) {
		return s3keys.EncodeChunkRefRC(s3keys.ChunkRefRC{Count: 1}), nil
	}
	return s.MVCCStore.GetAt(ctx, key, ts)
}

func TestS3BlobWriterPinPublicationAtScan(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	sha := sha256.Sum256([]byte("same SHA"))
	st := &publishAtPinScan{MVCCStore: h.server.store, sha: sha}
	h.server.store = st
	t.Run("positive-count", func(t *testing.T) {
		// A live blob is common. Do not issue a range scan per blob.
		dispatchS3ChunkRefAccountingTest(t, h, &kv.Elem[kv.OP]{Op: kv.Put, Key: s3keys.ChunkRefRCKey(sha), Value: s3keys.EncodeChunkRefRC(s3keys.ChunkRefRC{Count: 1})})
		ref, err := h.server.ReadOrphanReference(t.Context(), sha)
		require.NoError(t, err)
		require.True(t, ref.Found)
		require.False(t, st.seen)
	})
	t.Run("orphan", func(t *testing.T) {
		st.seen = false
		dispatchS3ChunkRefAccountingTest(t, h, &kv.Elem[kv.OP]{Op: kv.Del, Key: s3keys.ChunkRefRCKey(sha)})
		ref, err := h.server.ReadOrphanReference(t.Context(), sha)
		require.NoError(t, err)
		require.True(t, st.seen)
		require.True(t, ref.Found)
		rc, ok := s3keys.DecodeChunkRefRC(ref.Value)
		require.True(t, ok)
		require.EqualValues(t, 1, rc.Count)
	})
	t.Run("queue", func(t *testing.T) {
		st.seen = false
		entry := s3keys.ChunkBlobGCQueueEntry{CommitTS: 123, ContentSHA256: sha}
		dispatchS3ChunkRefAccountingTest(t, h,
			&kv.Elem[kv.OP]{Op: kv.Put, Key: s3keys.ChunkBlobGCQueueKey(entry.CommitTS, sha)},
			&kv.Elem[kv.OP]{Op: kv.Put, Key: s3keys.ChunkRefRCKey(sha), Value: s3keys.EncodeChunkRefRC(s3keys.ChunkRefRC{QueuedAtTS: entry.CommitTS})})
		require.ErrorIs(t, h.server.DeleteGCQueueEntryIfUnreferenced(t.Context(), entry), s3keys.ErrQueueEntryChanged)
		require.True(t, st.seen)
	})
}

func TestS3BlobWriterPinLaggingExpiry(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/"+pinTestBucket, "").Code)
	pending := startPinnedBlobPut(t, h, "delayed", []byte("stalled writer"))
	pin := pending.upload.writerPins[0]
	// A different shard has advanced the global watermark past a
	// possible expiry. The pin may still be visible to the local read.
	h.server.clock().SetPhysicalCeiling(time.Now().Add(2 * s3keys.DefaultChunkBlobGCGracePeriod).UnixMilli())
	watermark := dispatchS3ChunkRefAccountingTest(t, h, &kv.Elem[kv.OP]{Op: kv.Put, Key: []byte("unrelated")})
	require.Less(t, pin.stamp, s3keys.ChunkBlobGCGraceBoundary(watermark, s3keys.DefaultChunkBlobGCGracePeriod))
	require.Len(t, blobPinRows(t, h), 1)
	require.ErrorIs(t, pending.publish(t), store.ErrWriteConflict)
}

func TestS3BlobWriterPinPoisonPage(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	var digest [32]byte
	bad := s3keys.ChunkBlobPinKey(digest, [s3keys.ChunkBlobPinNonceSize]byte{})
	elems := []*kv.Elem[kv.OP]{{Op: kv.Put, Key: bad, Value: []byte("malformed")}}
	for i := range s3MetaBatchOps + 1 {
		var nonce [s3keys.ChunkBlobPinNonceSize]byte
		nonce[0] = byte(i + 1)
		key := s3keys.ChunkBlobPinKey(digest, nonce)
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Put, Key: key, Value: binary.BigEndian.AppendUint64(nil, 1)})
	}
	dispatchS3ChunkRefAccountingTest(t, h, elems...)
	payload := []byte("unrelated")
	sha := sha256.Sum256(payload)
	require.NoError(t, NewS3BlobFetchServer(h.st, nil).storeChunkBlob(t.Context(), sha, payload, 10))
	key := s3keys.ChunkRefKey(pinTestBucket, 1, "old", "v", 1, 0)
	ref, err := s3keys.EncodeChunkRefValue(s3keys.ChunkRefValue{ContentSHA256: sha, Size: uint64(len(payload))})
	require.NoError(t, err)
	dispatchS3ChunkRefAccountingTest(t, h, &kv.Elem[kv.OP]{Op: kv.Put, Key: key, Value: ref})
	dispatchS3ChunkRefAccountingTest(t, h, &kv.Elem[kv.OP]{Op: kv.Del, Key: key})
	h.server.clock().SetPhysicalCeiling(time.Now().Add(2 * s3keys.DefaultChunkBlobGCGracePeriod).UnixMilli())
	local, err := store.NewChunkBlobLocalStore(h.st)
	require.NoError(t, err)
	sweepers, _, err := h.server.buildBlobGCWorkers([]store.ChunkBlobLocalStore{local}, h.server.clock().Next)
	require.NoError(t, err)
	require.ErrorContains(t, sweepers[0].SweepOnce(t.Context()), "malformed writer pin")
	rows := blobPinRows(t, h)
	require.Len(t, rows, 1)
	require.Equal(t, bad, rows[0].Key)
	_, found, err := local.ChunkBlobWrittenAt(t.Context(), sha)
	require.NoError(t, err)
	require.False(t, found)
}

// Include the local metadata work of both registration and consumption.
// Payload I/O, replication and Raft latency are outside this benchmark.
func BenchmarkS3BlobWriterPin(b *testing.B) {
	ctx := b.Context()
	st := store.NewMVCCStore()
	defer st.Close()
	s := NewS3Server(nil, "", st, newLocalAdapterCoordinator(st), nil)
	defer s.Stop()
	digest := sha256.Sum256([]byte("same payload"))
	b.ReportAllocs()
	for b.Loop() {
		pin, err := s.registerS3BlobWriter(ctx, digest)
		if err != nil {
			b.Fatal(err)
		}
		request, snapshot, err := s.beginS3BlobRead(ctx, "benchmark writer publication")
		if err != nil {
			b.Fatal(err)
		}
		read := snapshot.TransactionTimestamp()
		commitTS, err := s.nextTxnCommitTS(request.Context(), read.Timestamp())
		if err != nil {
			request.Close()
			b.Fatal(err)
		}
		req := &kv.OperationGroup[kv.OP]{IsTxn: true, StartTS: read.Timestamp(), CommitTS: commitTS}
		err = s.dispatchS3ReferenceMutation(read.WithDispatchVoucher(request.Context()), req, []s3BlobWriterPin{pin}, snapshot)
		request.Close()
		if err != nil {
			b.Fatal(err)
		}
	}
}

// Fail only ticket retirement, leaving registration and queue work available.
type rejectBlobPinExpiry struct {
	*s3OCCReproCoordinator
	err      error
	attempts int
}

func (c *rejectBlobPinExpiry) Dispatch(ctx context.Context, req *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	for _, elem := range req.Elems {
		if elem.Op == kv.Del && s3keys.ValidChunkBlobPinKey(elem.Key) {
			c.attempts++
			return nil, c.err
		}
	}
	return c.s3OCCReproCoordinator.Dispatch(ctx, req)
}

func TestS3BlobWriterPinExpiryDispatchFailure(t *testing.T) {
	operationalErr := errors.New("pin retirement unavailable")
	for _, tc := range []struct {
		name        string
		dispatchErr error
		wantErr     error
	}{
		{name: "operational", dispatchErr: operationalErr, wantErr: operationalErr},
		{name: "write-conflict", dispatchErr: store.ErrWriteConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newS3OCCReproModeHarness(t, false, true)
			_, err := h.server.registerS3BlobWriter(t.Context(), sha256.Sum256([]byte("abandoned")))
			require.NoError(t, err)
			before := blobPinRows(t, h)
			require.Len(t, before, 1)
			h.server.clock().SetPhysicalCeiling(time.Now().Add(2 * s3keys.DefaultChunkBlobGCGracePeriod).UnixMilli())
			local, err := store.NewChunkBlobLocalStore(h.st)
			require.NoError(t, err)
			sweepers, _, err := h.server.buildBlobGCWorkers([]store.ChunkBlobLocalStore{local}, h.server.clock().Next)
			require.NoError(t, err)
			rejected := &rejectBlobPinExpiry{s3OCCReproCoordinator: h.coord, err: tc.dispatchErr}
			h.server.coordinator = rejected
			for _, run := range []func(context.Context) error{h.server.ExpireChunkBlobWriterPins, sweepers[0].SweepOnce} {
				err := run(t.Context())
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
				} else {
					require.NoError(t, err, "a write conflict is retried on a later pass")
				}
				after := blobPinRows(t, h)
				require.Len(t, after, 1)
				require.Equal(t, before[0].Key, after[0].Key)
				require.Equal(t, before[0].Value, after[0].Value)
			}
			require.Equal(t, 2, rejected.attempts)
			h.server.coordinator = h.coord
			require.NoError(t, sweepers[0].SweepOnce(t.Context()))
			require.Empty(t, blobPinRows(t, h), "a later successful pass must retire the retained ticket")
		})
	}
}
