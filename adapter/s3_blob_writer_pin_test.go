package adapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/kv"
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
	t.Cleanup(state.readPin.Release)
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
			require.NoError(t, h.server.expireS3BlobWriterPins(t.Context()))
			require.Len(t, blobPinRows(t, h), 1)
			// Seed an old timestamp before the publish snapshot. Only the
			// reaper may remove the ticket. Its delete must conflict even
			// when the writer already read the matching value.
			pin := &pending.upload.writerPins[0]
			pin.stamp = 1
			dispatchS3ChunkRefAccountingTest(t, h, &kv.Elem[kv.OP]{Op: kv.Put, Key: pin.key, Value: binary.BigEndian.AppendUint64(nil, pin.stamp)})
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
				require.NoError(t, h.server.expireS3BlobWriterPins(t.Context()))
				park.releaseNow()
				select {
				case err := <-done:
					require.ErrorIs(t, err, store.ErrWriteConflict)
				case <-time.After(s3OCCReproWaitTimeout):
					t.Fatal("publication did not return")
				}
			} else {
				require.NoError(t, h.server.expireS3BlobWriterPins(t.Context()))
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
	// Both writers crash with a newer local payload but no new count.
	// Age just the tickets. The next pass must handle both in one page.
	var abandoned []*kv.Elem[kv.OP]
	for _, name := range []string{"first", "second"} {
		writer := startPinnedBlobPut(t, h, name, body)
		abandoned = append(abandoned, &kv.Elem[kv.OP]{Op: kv.Put, Key: writer.upload.writerPins[0].key, Value: binary.BigEndian.AppendUint64(nil, 1)})
	}
	dispatchS3ChunkRefAccountingTest(t, h, abandoned...)
	local, err := store.NewChunkBlobLocalStore(h.st)
	require.NoError(t, err)
	written, found, err := local.ChunkBlobWrittenAt(t.Context(), sha)
	require.NoError(t, err)
	require.True(t, found)
	require.Greater(t, written, queued)
	require.NoError(t, h.server.expireS3BlobWriterPins(t.Context()))
	require.Empty(t, blobPinRows(t, h))
	rc := readS3ChunkRefRCTest(t, h, sha)
	require.Zero(t, rc.Count)
	require.Greater(t, rc.QueuedAtTS, written, "an abandoned re-anchor cannot block the queue forever")
	_, err = h.st.GetAt(t.Context(), s3keys.ChunkBlobGCQueueKey(queued, sha), ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	sweep, err := s3keys.NewChunkBlobSweeper(s3keys.ChunkBlobSweeperOptions{
		Store: h.server, Local: local, GracePeriod: time.Millisecond, NowTS: func() uint64 { return rc.QueuedAtTS + (10 << 16) },
	})
	require.NoError(t, err)
	require.NoError(t, sweep.SweepOnce(t.Context()))
	_, found, err = local.ChunkBlobWrittenAt(t.Context(), sha)
	require.NoError(t, err)
	require.False(t, found)
}

func TestS3BlobWriterPinMalformedRecord(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/"+pinTestBucket, "").Code)
	payload := []byte("uncertain")
	pending := startPinnedBlobPut(t, h, "object", payload)
	key := pending.upload.writerPins[0].key
	dispatchS3ChunkRefAccountingTest(t, h, &kv.Elem[kv.OP]{Op: kv.Put, Key: key, Value: []byte("bad")})
	require.ErrorContains(t, h.server.expireS3BlobWriterPins(t.Context()), "malformed writer pin")
	require.ErrorContains(t, pending.publish(t), "writer pin changed")
	ref, err := h.server.ReadOrphanReference(t.Context(), sha256.Sum256(payload))
	require.NoError(t, err)
	require.True(t, ref.Pinned)
	require.False(t, ref.Found)
	require.Len(t, blobPinRows(t, h), 1)
}

func TestS3BlobWriterPinExpiryBoundary(t *testing.T) {
	t.Parallel()
	key := s3keys.ChunkBlobPinKey(sha256.Sum256([]byte("at boundary")), [s3keys.ChunkBlobPinNonceSize]byte{})
	rows := []*store.KVPair{{Key: key, Value: binary.BigEndian.AppendUint64(nil, 41)}}
	req, _, err := expiredS3BlobPins(rows, 41)
	require.NoError(t, err)
	require.Empty(t, req.Elems)
	req, digests, err := expiredS3BlobPins(rows, 42)
	require.NoError(t, err)
	require.Len(t, req.Elems, 1)
	require.Len(t, digests, 1)
	require.Equal(t, kv.Del, req.Elems[0].Op)
	require.Equal(t, [][]byte{key}, req.ReadKeys)
}
