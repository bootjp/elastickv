// Package raftentry defines the canonical digest of a plaintext Raft entry.
package raftentry

import (
	"crypto/sha256"
	"encoding/binary"
)

// Digest binds the entry type and length to its payload.
func Digest(entryType int32, payload []byte) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write([]byte("elastickv/raft-entry/v1\x00"))
	var framed [12]byte
	binary.BigEndian.PutUint32(framed[:4], uint32(entryType)) //nolint:gosec // preserves the signed protobuf enum's canonical 32-bit representation.
	binary.BigEndian.PutUint64(framed[4:], uint64(len(payload)))
	_, _ = h.Write(framed[:])
	_, _ = h.Write(payload)
	var digest [sha256.Size]byte
	copy(digest[:], h.Sum(nil))
	return digest
}
