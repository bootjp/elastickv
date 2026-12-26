package adapter

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type s3BlobWriterPin struct {
	key   []byte
	stamp uint64
}

// Register before the first local or remote write. A failed or ambiguous
// attempt leaves a ticket for the reaper, never an unprotected publisher.
func (s *S3Server) persistPinnedS3Chunk(ctx context.Context, refKey, data []byte) ([]byte, s3BlobWriterPin, error) {
	sha := sha256.Sum256(data)
	pin, err := s.registerS3BlobWriter(ctx, sha)
	if err != nil {
		return nil, s3BlobWriterPin{}, err
	}
	ref, err := s.persistS3ChunkBlob(ctx, refKey, sha, data, pin.stamp)
	if err != nil {
		return nil, s3BlobWriterPin{}, err
	}
	encoded, err := s3keys.EncodeChunkRefValue(ref)
	return encoded, pin, errors.WithStack(err)
}

func (s *S3Server) registerS3BlobWriter(ctx context.Context, sha [sha256.Size]byte) (s3BlobWriterPin, error) {
	var nonce [s3keys.ChunkBlobPinNonceSize]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return s3BlobWriterPin{}, errors.WithStack(err)
	}
	read, err := s.beginTxnReadTimestamp(ctx, "s3 blob pin: register writer")
	if err != nil {
		return s3BlobWriterPin{}, err
	}
	hold := s.pinReadTS(read.Timestamp())
	defer hold.Release()
	stamp, err := s.nextTxnCommitTS(ctx, read.Timestamp())
	if err != nil {
		return s3BlobWriterPin{}, err
	}
	key := s3keys.ChunkBlobPinKey(sha, nonce)
	value := binary.BigEndian.AppendUint64(nil, stamp)
	err = s.dispatchS3MetadataMutation(read.WithDispatchVoucher(ctx), &kv.OperationGroup[kv.OP]{
		IsTxn: true, StartTS: read.Timestamp(), CommitTS: stamp,
		Elems: []*kv.Elem[kv.OP]{{Op: kv.Put, Key: key, Value: value}},
	})
	if err != nil {
		return s3BlobWriterPin{}, errors.Wrap(err, "register s3 blob writer")
	}
	return s3BlobWriterPin{key: key, stamp: stamp}, nil
}

// A pin is consumed by exactly one reference transaction. Expiry is a
// conflicting Raft delete. A writer paused across it must lose even if it
// already read the ticket and has not yet dispatched.
func (s *S3Server) dispatchS3ReferenceMutation(ctx context.Context, req *kv.OperationGroup[kv.OP], pins []s3BlobWriterPin, snapshot kv.ReadSnapshot) error {
	if len(pins) != 0 && snapshot.Timestamp() != req.StartTS {
		return kv.ErrReadSnapshotScope
	}
	// An expiry above StartTS conflicts on the pin. If a different
	// shard has already advanced StartTS past a possible expiry, the
	// local read might still see that pin before its delete applies.
	boundary := s3keys.ChunkBlobGCGraceBoundary(req.StartTS, s3keys.DefaultChunkBlobGCGracePeriod)
	for _, pin := range pins {
		if pin.stamp < boundary {
			return errors.Wrap(store.ErrWriteConflict, "s3 blob writer pin expired")
		}
		value, err := s.s3BlobGet(ctx, snapshot, pin.key)
		if errors.Is(err, store.ErrKeyNotFound) {
			return errors.Wrap(store.ErrWriteConflict, "s3 blob writer pin expired")
		}
		if err != nil {
			return errors.Wrap(err, "read s3 blob writer pin")
		}
		if len(value) != s3BlobPinStampBytes || binary.BigEndian.Uint64(value) != pin.stamp {
			return errors.New("s3 blob writer pin changed")
		}
		req.ReadKeys = append(req.ReadKeys, pin.key)
		req.Elems = append(req.Elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: pin.key})
	}
	return s.dispatchS3MetadataMutation(ctx, req)
}

const s3BlobPinStampBytes = 8
