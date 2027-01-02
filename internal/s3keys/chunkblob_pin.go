package s3keys

import (
	"bytes"
	"encoding/hex"
)

// ChunkBlobPinPrefix is reserved for replicated writer tickets. The SHA
// precedes the nonce so a GC reader needs at most one row per candidate.
const ChunkBlobPinPrefix = "!s3|chunkblob-pin|"

const ChunkBlobPinNonceSize = 16

func ChunkBlobPinScanPrefix(sha [chunkBlobSHA256Bytes]byte) []byte {
	key := hex.AppendEncode([]byte(ChunkBlobPinPrefix), sha[:])
	return append(key, '|')
}

func ChunkBlobPinKey(sha [chunkBlobSHA256Bytes]byte, nonce [ChunkBlobPinNonceSize]byte) []byte {
	return hex.AppendEncode(ChunkBlobPinScanPrefix(sha), nonce[:])
}

// ValidChunkBlobPinKey reports whether key is a canonical writer pin.
func ValidChunkBlobPinKey(key []byte) bool {
	_, ok := ChunkBlobPinSHA(key)
	return ok
}

// ChunkBlobPinSHA returns the protected digest only for canonical keys.
func ChunkBlobPinSHA(key []byte) ([chunkBlobSHA256Bytes]byte, bool) {
	encoded, ok := bytes.CutPrefix(key, []byte(ChunkBlobPinPrefix))
	if !ok || len(encoded) != chunkBlobSHA256HexBytes+1+2*ChunkBlobPinNonceSize || encoded[chunkBlobSHA256HexBytes] != '|' {
		return [chunkBlobSHA256Bytes]byte{}, false
	}
	sha, ok := decodeSHAHex(encoded[:chunkBlobSHA256HexBytes], [chunkBlobSHA256Bytes]byte{})
	if !ok {
		return [chunkBlobSHA256Bytes]byte{}, false
	}
	var nonce [ChunkBlobPinNonceSize]byte
	_, err := hex.Decode(nonce[:], encoded[chunkBlobSHA256HexBytes+1:])
	if err != nil || !bytes.Equal(key, ChunkBlobPinKey(sha, nonce)) {
		return [chunkBlobSHA256Bytes]byte{}, false
	}
	return sha, true
}
