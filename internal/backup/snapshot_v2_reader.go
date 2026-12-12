package backup

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"io"

	"github.com/bootjp/elastickv/internal/memcomparable"
	cockroachdberr "github.com/cockroachdb/errors"
)

// V2 doubles embedded zero bytes and adds a format tag, segment terminator,
// and inverted timestamp. Match store.pebbleKeyFormat.maxEncodedKeySize.
const maxSnapshotV2EncodedKeySize = 2*maxSnapshotStoredKeySize + 3 + snapshotTSSize

var ErrSnapshotV2Checksum = cockroachdberr.New("backup: MemComparable snapshot checksum mismatch")
var ErrSnapshotV2Key = cockroachdberr.New("backup: invalid MemComparable snapshot key")

// readPebbleV2Stream reads the self-delimiting v2 payload and verifies its
// SHA-256 footer before accepting the end of the stream.
func readPebbleV2Stream(br *bufio.Reader, fn func(SnapshotHeader, SnapshotEntry) error) (SnapshotHeader, error) {
	var magic [PebbleSnapshotMagicLen]byte
	if _, err := io.ReadFull(br, magic[:]); err != nil {
		return SnapshotHeader{}, cockroachdberr.WithStack(truncatedIfEOF(err))
	}
	if string(magic[:]) != PebbleSnapshotV2Magic {
		return SnapshotHeader{}, cockroachdberr.WithStack(ErrSnapshotBadMagic)
	}
	sum := sha256.New()
	body := io.TeeReader(br, sum)
	var ts uint64
	if err := binary.Read(body, binary.LittleEndian, &ts); err != nil {
		return SnapshotHeader{}, truncatedIfEOF(err)
	}
	header := SnapshotHeader{LastCommitTS: ts, memComparable: true}
	var keyBuf, valBuf []byte
	for {
		length, eof, err := readEntryLen(body)
		if err != nil {
			return header, err
		}
		if eof {
			return header, cockroachdberr.WithStack(ErrSnapshotTruncated)
		}
		if length == 0 {
			break
		}
		if err := readPebbleV2Entry(body, length, &keyBuf, &valBuf, header, fn); err != nil {
			return header, err
		}
	}
	return header, readPebbleV2Checksum(br, sum.Sum(nil))
}

func readPebbleV2Entry(body io.Reader, length uint64, keyBuf, valBuf *[]byte, header SnapshotHeader,
	fn func(SnapshotHeader, SnapshotEntry) error,
) error {
	if length > maxSnapshotV2EncodedKeySize {
		return cockroachdberr.WithStack(ErrSnapshotKeyTooLarge)
	}
	var err error
	*keyBuf, err = readExactGrow(body, (*keyBuf)[:0], length)
	if err != nil {
		return err
	}
	*valBuf, err = readEntryValue(body, valBuf)
	if err != nil {
		return err
	}
	legacy, err := decodeV2SnapshotKey(*keyBuf)
	if err != nil {
		return err
	}
	return emitRawEntry(legacy, *valBuf, header, fn)
}

func readPebbleV2Checksum(br *bufio.Reader, want []byte) error {
	var digest [sha256.Size]byte
	if _, err := io.ReadFull(br, digest[:]); err != nil {
		return truncatedIfEOF(err)
	}
	if !bytes.Equal(digest[:], want) {
		return cockroachdberr.WithStack(ErrSnapshotV2Checksum)
	}
	return expectEndOfPayload(br)
}

func decodeV2SnapshotKey(raw []byte) ([]byte, error) {
	const minimumTaggedKeySize = 2
	if len(raw) < minimumTaggedKeySize {
		return nil, cockroachdberr.WithStack(ErrSnapshotV2Key)
	}
	switch raw[0] {
	case 0:
		if isPebbleOperationalKey(raw[1:]) || bytes.Equal(raw[1:], []byte(pebbleRebasedLogicalRulesKey)) {
			return raw[1:], nil
		}
	case 1:
		key, suffix, ok := memcomparable.ConsumeSegment(nil, raw[1:])
		if ok && len(suffix) == snapshotTSSize && len(key) <= maxSnapshotStoredKeySize {
			return append(key, suffix...), nil
		}
	}
	return nil, cockroachdberr.WithStack(ErrSnapshotV2Key)
}
