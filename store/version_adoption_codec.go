package store

import (
	"encoding/binary"

	"github.com/cockroachdb/errors"
)

const adoptedVersionMask byte = 1 << 3
const maxValueHeaderSize = valueHeaderSize + timestampSize

// Adoption uses a persisted, group-local logical epoch, not a Raft index.
// The epoch survives snapshot-based rebootstrap with a new log index space.
// Import never trusts a source epoch; authorized local promotion assigns it.
func writeVersionHeaderBytes(dst []byte, tombstone bool, expireAt uint64, encState byte, adoptionEpoch uint64) int {
	writeValueHeaderBytes(dst, tombstone, expireAt, encState)
	if adoptionEpoch == 0 {
		return valueHeaderSize
	}
	dst[0] |= adoptedVersionMask
	binary.LittleEndian.PutUint64(dst[valueHeaderSize:], adoptionEpoch)
	return maxValueHeaderSize
}

func decodeValueAdoptionEpoch(data []byte) (uint64, error) {
	if data[0]&adoptedVersionMask == 0 {
		return 0, nil
	}
	if len(data) < maxValueHeaderSize {
		return 0, errors.New("store: truncated version adoption header")
	}
	epoch := binary.LittleEndian.Uint64(data[valueHeaderSize:])
	if epoch == 0 {
		return 0, errors.New("store: zero version adoption epoch")
	}
	return epoch, nil
}

func versionValueHeaderSize(adoptionEpoch uint64) int {
	if adoptionEpoch == 0 {
		return valueHeaderSize
	}
	return maxValueHeaderSize
}

func encodeAdoptedValue(val []byte, tombstone bool, expireAt uint64, encState byte, adoptionEpoch uint64) []byte {
	headerSize := versionValueHeaderSize(adoptionEpoch)
	buf := make([]byte, headerSize+len(val))
	writeVersionHeaderBytes(buf, tombstone, expireAt, encState, adoptionEpoch)
	copy(buf[headerSize:], val)
	return buf
}
