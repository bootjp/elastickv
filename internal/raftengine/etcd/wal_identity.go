package etcd

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
)

// WALIdentity is independently provisioned, never inferred from a policy cache.
type WALIdentity struct {
	Identity          raftbootstrap.Identity
	NodeID            uint64
	BaselineDigest    raftbootstrap.Digest
	PreparationDigest raftbootstrap.Digest
}

var ErrWALIdentity = errors.New("native WAL identity invalid or mismatched")

const walIdentitySize = 8 + 16 + 8 + 8 + 32 + sha256.Size
const walPreparationIdentitySize = walIdentitySize + sha256.Size

func validateNativeIdentityConfig(cfg OpenConfig) error {
	if _, err := encodeWALIdentity(cfg.NativeIdentity); err != nil {
		return err
	}
	if cfg.NativeIdentity != nil && cfg.NativeIdentity.NodeID != cfg.NodeID {
		return ErrWALIdentity
	}
	return nil
}

func encodeWALIdentity(id *WALIdentity) ([]byte, error) {
	if id == nil {
		return nil, nil
	}
	if id.Identity.Cluster == (raftbootstrap.UUID{}) || id.NodeID == 0 || id.BaselineDigest == (raftbootstrap.Digest{}) {
		return nil, ErrWALIdentity
	}
	size := walIdentitySize
	if id.PreparationDigest != (raftbootstrap.Digest{}) {
		size = walPreparationIdentitySize
	}
	b := make([]byte, size)
	copy(b, "EKVWID01")
	if size == walPreparationIdentitySize {
		copy(b, "EKVWID02")
	}
	copy(b[8:24], id.Identity.Cluster[:])
	binary.BigEndian.PutUint64(b[24:32], id.Identity.Group)
	binary.BigEndian.PutUint64(b[32:40], id.NodeID)
	copy(b[40:72], id.BaselineDigest[:])
	payloadEnd := len(b) - sha256.Size
	if size == walPreparationIdentitySize {
		copy(b[72:payloadEnd], id.PreparationDigest[:])
	}
	digest := sha256.Sum256(b[:payloadEnd])
	copy(b[payloadEnd:], digest[:])
	return b, nil
}

func verifyWALIdentity(metadata []byte, expected *WALIdentity) error {
	if expected == nil {
		// A bound WAL cannot be downgraded by removing operator configuration.
		// Recognize the frame even when its payload is truncated or corrupt.
		if bytes.HasPrefix(metadata, []byte("EKVWID01")) || bytes.HasPrefix(metadata, []byte("EKVWID02")) {
			return ErrWALIdentity
		}
		return nil
	}
	canonical, err := encodeWALIdentity(expected)
	if err != nil {
		return err
	}
	if !bytes.Equal(metadata, canonical) {
		return ErrWALIdentity
	}
	return nil
}

// The first two records of each native segment are its CRC and metadata.
// Resolve only the missing v2 preparation field under exclusive root ownership.
// The canonical WAL reader subsequently checks the full identity again.
func receivedPreflightIdentity(dir string, hint *WALIdentity) (*WALIdentity, error) {
	if hint.PreparationDigest != (raftbootstrap.Digest{}) || !wal.Exist(dir) {
		return hint, nil
	}
	metadata, err := receivedWALMetadata(dir)
	if err != nil {
		return nil, err
	}
	resolved := *hint
	if len(metadata) == walPreparationIdentitySize && bytes.HasPrefix(metadata, []byte("EKVWID02")) {
		copy(resolved.PreparationDigest[:], metadata[walIdentitySize-sha256.Size:walPreparationIdentitySize-sha256.Size])
	}
	if err := verifyWALIdentity(metadata, &resolved); err != nil {
		return nil, err
	}
	return &resolved, nil
}

func receivedWALMetadata(dir string) ([]byte, error) {
	inv, err := inspectNamespaceWAL(dir)
	if err != nil {
		return nil, err
	}
	f, err := openBaselineEntry(filepath.Join(dir, inv.segments[0]), 0)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var metadata []byte
	found := errors.New("read segment metadata")
	_, err = decodeReceivedSegment(f, info, 0, func(rec *walpb.Record) error {
		metadata = rec.Data // decoder requires CRC followed by metadata
		return found
	})
	if errors.Is(err, found) {
		return metadata, nil
	}
	if err != nil {
		return nil, err
	}
	return nil, ErrWALIdentity
}

func copyWALIdentity(ids []*WALIdentity) *WALIdentity {
	if len(ids) == 0 || ids[0] == nil {
		return nil
	}
	id := *ids[0]
	return &id
}
