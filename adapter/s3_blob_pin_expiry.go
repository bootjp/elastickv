package adapter

import (
	"context"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// A writer can stop before its first local write. Scan the ticket
// namespace independently of payload versions and of the GC queue.
func (s *S3Server) expireS3BlobWriterPins(ctx context.Context) error {
	start := []byte(s3keys.ChunkBlobPinPrefix)
	end := prefixScanEnd(start)
	for len(start) != 0 {
		next, err := s.expireS3BlobPinPage(ctx, start, end)
		if err != nil && !errors.Is(err, store.ErrWriteConflict) {
			return err
		}
		// A conflict means another reaper or a publisher won. Any other
		// expired tickets in this batch remain safe for the next pass.
		start = next
	}
	return nil
}

func (s *S3Server) expireS3BlobPinPage(ctx context.Context, start, end []byte) ([]byte, error) {
	read, err := s.beginTxnReadTimestamp(ctx, "s3 gc: expire writer pins")
	if err != nil {
		return nil, err
	}
	hold := s.pinReadTS(read.Timestamp())
	defer hold.Release()
	rows, err := requestScanAt(ctx, s.store, start, end, s3MetaBatchOps+1, read.Timestamp())
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var next []byte
	if len(rows) > s3MetaBatchOps {
		next = append([]byte(nil), rows[s3MetaBatchOps].Key...)
		rows = rows[:s3MetaBatchOps]
	}
	boundary := s3keys.ChunkBlobGCGraceBoundary(read.Timestamp(), s3keys.DefaultChunkBlobGCGracePeriod)
	req, digests, err := expiredS3BlobPins(rows, boundary)
	if err != nil || len(req.Elems) == 0 {
		return next, err
	}
	req.StartTS = read.Timestamp()
	req.CommitTS, err = s.nextTxnCommitTS(ctx, req.StartTS)
	if err != nil {
		return nil, err
	}
	for _, sha := range digests {
		if err := s.requeueAbandonedS3Blob(ctx, req, sha); err != nil {
			return next, err
		}
	}
	return next, s.dispatchS3MetadataMutation(read.WithDispatchVoucher(ctx), req)
}

func expiredS3BlobPins(rows []*store.KVPair, boundary uint64) (*kv.OperationGroup[kv.OP], [][32]byte, error) {
	req := &kv.OperationGroup[kv.OP]{IsTxn: true}
	var digests [][32]byte
	for _, row := range rows {
		sha, ok := s3keys.ChunkBlobPinSHA(row.Key)
		if !ok || len(row.Value) != s3BlobPinStampBytes || binary.BigEndian.Uint64(row.Value) == 0 {
			return nil, nil, errors.New("s3 gc: malformed writer pin")
		}
		if binary.BigEndian.Uint64(row.Value) >= boundary {
			continue
		}
		req.ReadKeys = append(req.ReadKeys, row.Key)
		req.Elems = append(req.Elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: row.Key})
		// A range scan returns tickets for the same digest together.
		if len(digests) == 0 || digests[len(digests)-1] != sha {
			digests = append(digests, sha)
		}
	}
	return req, digests, nil
}

// An abandoned upload may have re-anchored the bytes after the last
// dereference. The sweeper cannot unlink that newer version under the old
// queue entry. Restart its grace window atomically with retiring the pin.
// Concurrent publication conflicts on the pin or on the count.
func (s *S3Server) requeueAbandonedS3Blob(ctx context.Context, req *kv.OperationGroup[kv.OP], sha [32]byte) error {
	key := s3keys.ChunkRefRCKey(sha)
	rc, err := s.readS3ChunkRefRCAt(ctx, key, req.StartTS)
	if err != nil || rc.Count != 0 || !rc.Queued() {
		return err
	}
	if rc.QueuedAtTS >= req.CommitTS {
		return errors.New("s3 gc: non-increasing queue timestamp")
	}
	old := s3keys.ChunkBlobGCQueueKey(rc.QueuedAtTS, sha)
	rc.QueuedAtTS = req.CommitTS
	req.ReadKeys = append(req.ReadKeys, key, old)
	req.Elems = append(req.Elems,
		&kv.Elem[kv.OP]{Op: kv.Del, Key: old},
		&kv.Elem[kv.OP]{Op: kv.Put, Key: s3keys.ChunkBlobGCQueueKey(req.CommitTS, sha), Value: []byte{}},
		&kv.Elem[kv.OP]{Op: kv.Put, Key: key, Value: s3keys.EncodeChunkRefRC(rc)},
	)
	return nil
}
