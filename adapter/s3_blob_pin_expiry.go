package adapter

import (
	"context"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var errMalformedS3BlobPin = errors.New("s3 gc: malformed writer pin")

// ExpireChunkBlobWriterPins retires abandoned tickets even if the writer
// stopped before its first local write and no payload or queue entry exists.
func (s *S3Server) ExpireChunkBlobWriterPins(ctx context.Context) error {
	start := []byte(s3keys.ChunkBlobPinPrefix)
	end := prefixScanEnd(start)
	var warning error
	for len(start) != 0 {
		next, err := s.expireS3BlobPinPage(ctx, start, end)
		switch {
		case errors.Is(err, errMalformedS3BlobPin):
			// Keep malformed pins and report the problem once per pass.
			warning = errMalformedS3BlobPin
		case err != nil:
			return errors.Join(warning, err)
		}
		start = next
	}
	return warning
}

func (s *S3Server) expireS3BlobPinPage(ctx context.Context, start, end []byte) ([]byte, error) {
	request, snapshot, err := s.beginS3BlobRead(ctx, "s3 gc: expire writer pins")
	if err != nil {
		return nil, err
	}
	defer request.Close()
	ctx = request.Context()
	read := snapshot.TransactionTimestamp()
	rows, err := request.Scan(ctx, snapshot, start, end, s3MetaBatchOps+1)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var next []byte
	if len(rows) > s3MetaBatchOps {
		next = append([]byte(nil), rows[s3MetaBatchOps].Key...)
		rows = rows[:s3MetaBatchOps]
	}
	if len(rows) == 0 {
		return next, nil
	}
	// An idle cluster can keep the applied watermark at the newest pin
	// forever. Age the tickets against a fresh coordinator timestamp.
	now, err := s.nextTxnCommitTS(ctx, read.Timestamp())
	if err != nil {
		return nil, err
	}
	boundary := s3keys.ChunkBlobGCGraceBoundary(now, s3keys.DefaultChunkBlobGCGracePeriod)
	req, warning := expiredS3BlobPins(rows, boundary)
	if len(req.Elems) == 0 {
		return next, warning
	}
	req.StartTS = read.Timestamp()
	req.CommitTS = now
	// Never refresh the count or queue using an expiry snapshot.
	// A writer on another shard may have just published a reference.
	// A concurrent reaper or publisher can win a write conflict. The
	// other expired pins in the batch are safe until the next pass.
	if err := s.dispatchS3MetadataMutation(read.WithDispatchVoucher(ctx), req); err != nil && !errors.Is(err, store.ErrWriteConflict) {
		return next, err
	}
	return next, warning
}

func expiredS3BlobPins(rows []*store.KVPair, boundary uint64) (*kv.OperationGroup[kv.OP], error) {
	req := &kv.OperationGroup[kv.OP]{IsTxn: true}
	var warning error
	for _, row := range rows {
		if !s3keys.ValidChunkBlobPinKey(row.Key) || len(row.Value) != s3BlobPinStampBytes || binary.BigEndian.Uint64(row.Value) == 0 {
			warning = errMalformedS3BlobPin
			continue
		}
		if binary.BigEndian.Uint64(row.Value) >= boundary {
			continue
		}
		req.ReadKeys = append(req.ReadKeys, row.Key)
		req.Elems = append(req.Elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: row.Key})
	}
	return req, warning
}
