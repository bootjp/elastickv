package store

import (
	"encoding/binary"
	"math"
)

const wideColKeyLenSize = 4

// appendCollectionKey adds the length-prefixed user key after the family
// prefix. Callers reserve capacity for this component and any suffix.
func appendCollectionKey(dst, userKey []byte) []byte {
	dst = binary.BigEndian.AppendUint32(dst, collectionKeyLength(uint64(len(userKey))))
	return append(dst, userKey...)
}

// Existing keys store the low 32 bits of the user key length.
func collectionKeyLength(n uint64) uint32 {
	return uint32(n & math.MaxUint32)
}
