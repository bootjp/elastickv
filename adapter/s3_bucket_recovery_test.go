package adapter

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type s3BucketCleanupBlockingCoordinator struct {
	*s3OCCReproCoordinator
	blocked atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (c *s3BucketCleanupBlockingCoordinator) Dispatch(ctx context.Context, req *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	if s3OCCReproHasOp(req, kv.DelPrefix) && c.blocked.CompareAndSwap(false, true) {
		close(c.entered)
		select {
		case <-c.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return c.s3OCCReproCoordinator.Dispatch(ctx, req)
}

func TestS3DeleteBucketWithoutRecoverySweepsInline(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, false)
	u := h.startUpload("no-recovery")
	// The standalone server has no periodic scanner. Even without a
	// background slot it must attempt the sweep before returning.
	h.server.bucketCleanupSem = nil
	rec := h.do(http.MethodDelete, "/"+u.bucket, "")
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	for _, key := range [][]byte{u.uploadMetaKey, s3keys.BucketCleanupKey(u.bucket, u.generation)} {
		_, err := h.st.GetAt(t.Context(), key, ^uint64(0))
		require.ErrorIs(t, err, store.ErrKeyNotFound)
	}
}

// The tests below drive recovery explicitly to control its ordering with
// foreground operations. Model the service between periodic scans.
func enableManualBucketRecovery(t *testing.T, h *s3OCCReproHarness) {
	t.Helper()
	h.server.blobGC.mu.Lock()
	h.server.blobGC.recoveryDone = t.Context().Done()
	h.server.blobGC.mu.Unlock()
}

func TestS3DeleteBucketRespondsWhileCleanupIsBlocked(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, false)
	enableManualBucketRecovery(t, h)
	h.server.cleanupSem = make(chan struct{}, 1)
	h.server.bucketCleanupSem = make(chan struct{}, 1)
	u := h.startUpload("cleanup-overlap")
	coord := &s3BucketCleanupBlockingCoordinator{
		s3OCCReproCoordinator: h.coord,
		entered:               make(chan struct{}),
		release:               make(chan struct{}),
	}
	h.server.coordinator = coord
	release := sync.OnceFunc(func() { close(coord.release) })
	t.Cleanup(release)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := h.goHandle(func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := newS3TestRequest(http.MethodDelete, "/"+u.bucket, nil)
		h.server.handle(rec, req.WithContext(ctx))
		return rec
	})
	testutil.Closed(t, coord.entered, time.Second, "bucket cleanup did not reach DEL_PREFIX")
	select {
	case rec := <-done:
		require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	case <-time.After(time.Second):
		t.Fatal("DeleteBucket waited for the blocked cleanup")
	}
	cancel()

	marker := s3keys.BucketCleanupKey(u.bucket, u.generation)
	_, err := h.st.GetAt(t.Context(), marker, ^uint64(0))
	require.NoError(t, err)
	_, err = h.st.GetAt(t.Context(), u.uploadMetaKey, ^uint64(0))
	require.NoError(t, err)
	require.Equal(t, http.StatusNotFound, h.do(http.MethodHead, "/"+u.bucket, "").Code)

	require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/"+u.bucket, "").Code)
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, u.objectPath(), "new generation").Code)

	// A full bucket cleanup pool must leave room for another bucket's
	// object cleanup, whose blob keys have no durable bucket marker.
	const otherBucket = "other-bucket"
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/"+otherBucket, "").Code)
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/"+otherBucket+"/object", "obsolete").Code)
	blobPrefix := s3keys.BlobPrefixForBucket(otherBucket, 1)
	blobs, err := h.st.ScanAt(t.Context(), blobPrefix, prefixScanEnd(blobPrefix), 2, ^uint64(0))
	require.NoError(t, err)
	require.Len(t, blobs, 1)
	require.Equal(t, http.StatusNoContent, h.do(http.MethodDelete, "/"+otherBucket+"/object", "").Code)
	require.Eventually(t, func() bool {
		_, getErr := h.st.GetAt(t.Context(), blobs[0].Key, ^uint64(0))
		return errors.Is(getErr, store.ErrKeyNotFound)
	}, time.Second, time.Millisecond, "the object cleanup must run while the bucket cleanup is blocked")

	// Let the background cleanup finish after the deleting request was
	// canceled and the bucket was recreated.
	release()
	h.waitCleanups()
	_, err = h.st.GetAt(t.Context(), marker, ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = h.st.GetAt(t.Context(), u.uploadMetaKey, ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	rec := h.do(http.MethodGet, u.objectPath(), "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "new generation", rec.Body.String())
}

func TestS3BucketCleanupRecoveryAfterMetadataDeletion(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/bucket", "").Code)
	chunkRefKey, sha := seedS3CleanupChunkRef(t, h)
	readTimestamp, err := h.server.beginTxnReadTimestamp(t.Context(), "bucket cleanup recovery test")
	require.NoError(t, err)
	require.NoError(t, h.server.dispatchBucketDeleteTxn(t.Context(), readTimestamp, "bucket", 1))
	marker := s3keys.BucketCleanupKey("bucket", 1)
	_, err = h.st.GetAt(t.Context(), marker, ^uint64(0))
	require.NoError(t, err)
	_, err = h.st.GetAt(t.Context(), chunkRefKey, ^uint64(0))
	require.NoError(t, err)

	require.NoError(t, h.server.recoverPendingBucketDeletes(t.Context()))
	_, err = h.st.GetAt(t.Context(), marker, ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	_, err = h.st.GetAt(t.Context(), chunkRefKey, ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	require.Zero(t, readS3ChunkRefRCTest(t, h, sha).Count)
	require.NoError(t, h.server.recoverPendingBucketDeletes(t.Context()))
}

func TestS3BucketCleanupRecoveryOverlapsBackgroundCleanup(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, true)
	enableManualBucketRecovery(t, h)
	require.Equal(t, http.StatusOK, h.do(http.MethodPut, "/bucket", "").Code)
	key, sha := seedS3CleanupChunkRef(t, h)
	park := h.reads.addPark("chunk reference accounting", func(readKey []byte) bool {
		return bytes.Equal(readKey, key)
	})

	done := h.goHandle(func() *httptest.ResponseRecorder {
		return h.do(http.MethodDelete, "/bucket", "")
	})
	h.waitParked(park)
	rec := h.waitDone(done)
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())

	// The worker has read the old reference in its transaction. Recovery
	// may remove it and account for that removal before the worker resumes.
	require.NoError(t, h.server.recoverPendingBucketDeletes(t.Context()))
	rc := readS3ChunkRefRCTest(t, h, sha)
	require.Zero(t, rc.Count)
	require.NotZero(t, rc.QueuedAtTS)
	park.releaseNow()
	h.waitCleanups()
	require.Equal(t, rc, readS3ChunkRefRCTest(t, h, sha))
}

func TestS3BucketCleanupRecoveryRunsWithOffloadDisabled(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, false)
	enableManualBucketRecovery(t, h)
	h.server.blobOffloadGCReady.Store(false)
	u := h.startUpload("legacy-recovery")

	// Saturate the cleanup semaphore while deleting. Startup recovery must
	// still finish the cleanup from the durable marker in legacy mode.
	for range cap(h.server.bucketCleanupSem) {
		h.server.bucketCleanupSem <- struct{}{}
	}
	rec := h.do(http.MethodDelete, "/"+u.bucket, "")
	for range cap(h.server.bucketCleanupSem) {
		<-h.server.bucketCleanupSem
	}
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	marker := s3keys.BucketCleanupKey(u.bucket, u.generation)
	_, err := h.st.GetAt(t.Context(), marker, ^uint64(0))
	require.NoError(t, err)
	_, err = h.st.GetAt(t.Context(), u.uploadMetaKey, ^uint64(0))
	require.NoError(t, err)
	h.server.stopBlobGC()
	require.False(t, h.server.bucketRecoveryActive())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, h.server.StartBlobGC(ctx))
	require.True(t, h.server.bucketRecoveryActive())
	require.Eventually(t, func() bool {
		_, getErr := h.st.GetAt(t.Context(), marker, ^uint64(0))
		return errors.Is(getErr, store.ErrKeyNotFound)
	}, time.Second, time.Millisecond)
	_, err = h.st.GetAt(t.Context(), u.uploadMetaKey, ^uint64(0))
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	require.False(t, h.server.blobOffloadGCReady.Load())
	cancel()
	require.False(t, h.server.bucketRecoveryActive())
}

func TestS3AbortWithBusyBucketSweepers(t *testing.T) {
	h := newS3OCCReproModeHarness(t, false, false)
	u := h.startUpload("abort-under-load")
	require.Equal(t, http.StatusOK, h.uploadPart1(u, "abort me").Code)
	h.waitCleanups()
	_, ok := h.part1Descriptor(u)
	require.True(t, ok)
	require.NotEmpty(t, h.blobVersions(u))

	h.server.bucketCleanupSem = make(chan struct{}, 1)
	h.server.bucketCleanupSem <- struct{}{}
	defer func() { <-h.server.bucketCleanupSem }()
	h.server.cleanupSem = make(chan struct{}, 1)
	rec := h.do(http.MethodDelete, u.objectPath()+"?uploadId="+u.uploadID, "")
	require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	select {
	case h.server.cleanupSem <- struct{}{}:
		defer func() { <-h.server.cleanupSem }()
	case <-time.After(s3OCCReproWaitTimeout):
		t.Fatal("multipart cleanup did not finish")
	}
	_, ok = h.part1Descriptor(u)
	require.False(t, ok)
	require.Empty(t, h.blobVersions(u))
}
