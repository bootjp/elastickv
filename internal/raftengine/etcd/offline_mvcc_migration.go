package etcd

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io"
	"math"
	"path/filepath"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// ReadOfflineMVCCMigrationCut identifies a complete committed prefix without
// repairing the WAL or applying entries. It holds the same exclusive group
// and WAL ownership as other offline operations, supplied by the caller.
func ReadOfflineMVCCMigrationCut(ctx context.Context, dir string, ownership io.Closer) (commit uint64, digest string, err error) {
	if _, err := verifyBaselineOwnership(OfflineBaselineOptions{DataDir: dir, Ownership: ownership}); err != nil {
		return 0, "", err
	}
	image, err := readOfflineBaselineWAL(ctx, filepath.Join(dir, walDirName), nil, false)
	if err != nil {
		return 0, "", err
	}
	if err := verifyWALIdentity(image.metadata, nil); err != nil {
		return 0, "", errors.Wrap(err, "protected groups require a signed MVCC migration")
	}
	snapshot, err := selectBaselineSnapshot(dir, image)
	if err != nil {
		return 0, "", err
	}
	commit = image.hardState.GetCommit()
	base := snapshot.GetMetadata().GetIndex()
	if err := validateOfflineMVCCCommittedPrefix(ctx, image, base, snapshot.GetMetadata().GetTerm()); err != nil {
		return 0, "", err
	}
	metadata, err := proto.MarshalOptions{Deterministic: true}.Marshal(snapshot.GetMetadata())
	if err != nil {
		return 0, "", errors.WithStack(err)
	}
	payload, err := openBaselineSnapshotPayload(dir, snapshot)
	if err != nil {
		return 0, "", err
	}
	defer func() { err = errors.Join(err, payload.Close()) }()
	sum := sha256.New()
	_, _ = sum.Write([]byte("elastickv/offline-mvcc-candidate-cut/v1\x00"))
	_, _ = sum.Write(image.fileDigest[:])
	_, _ = sum.Write(binary.BigEndian.AppendUint64(nil, uint64(len(metadata))))
	_, _ = sum.Write(metadata)
	if _, err := io.Copy(sum, migrationContextReader{ctx, payload}); err != nil {
		return 0, "", errors.WithStack(err)
	}
	return commit, hex.EncodeToString(sum.Sum(nil)), nil
}

func validateOfflineMVCCCommittedPrefix(ctx context.Context, image *baselineWALImage, base, term uint64) error {
	commit, hardTerm := image.hardState.GetCommit(), image.hardState.GetTerm()
	if commit == 0 || commit == math.MaxUint64 || base > commit || commit-base > uint64(len(image.entries)) {
		return errors.New("MVCC migration requires a complete committed Raft prefix")
	}
	if hardTerm == 0 || term > hardTerm || (base != 0 && term == 0) {
		return errors.New("snapshot term is inconsistent with the recovered HardState")
	}
	return validateOfflineMVCCEntries(ctx, image, base, term, commit, hardTerm)
}

func validateOfflineMVCCEntries(ctx context.Context, image *baselineWALImage, base, term, commit, hardTerm uint64) error {
	for index := base + 1; index <= commit; index++ {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		entry := image.entries[index]
		if entry == nil || entry.GetTerm() == 0 || entry.GetTerm() < term || entry.GetTerm() > hardTerm {
			return errors.WithStack(errors.Newf("invalid committed WAL entry at index %d", index))
		}
		term = entry.GetTerm()
	}
	return nil
}

type migrationContextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r migrationContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, errors.WithStack(err)
	}
	n, err := r.r.Read(p)
	if errors.Is(err, io.EOF) {
		// io.Copy consumes the io.Reader EOF sentinel by identity.
		return n, io.EOF
	}
	return n, errors.WithStack(err)
}
