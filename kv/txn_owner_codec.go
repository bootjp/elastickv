package kv

import (
	"bytes"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/txnrecord"
	"github.com/cockroachdb/errors"
)

// A zero owner is always the legacy protocol. Only PREPARE carries the
// manifest. A resolver needs just the owner from a lock to finish a phase.
type txnOwner = txnrecord.Owner

const txnMetaVersionV6 = 6
const ownerMetaHeaderSize = 1 + len(txnOwner{}) + uint64FieldSize

func encodeOwnerMeta(m TxnMeta) []byte {
	if m.Owner == (txnOwner{}) || m.PrevCommitTS != 0 || m.DynamoItemReceipt || len(m.AttemptID) != 0 || len(m.OwnerManifest) > maxMarshaledCommandSize {
		return nil
	}
	base := ownerBaseMeta(m)
	b := make([]byte, 0, ownerMetaHeaderSize+len(m.OwnerManifest)+len(base))
	b = append(b, txnMetaVersionV6)
	b = append(b, m.Owner[:]...)
	b = binary.BigEndian.AppendUint64(b, uint64(len(m.OwnerManifest)))
	b = append(b, m.OwnerManifest...)
	return append(b, base...)
}

func ownerBaseMeta(m TxnMeta) []byte {
	m.Owner = txnOwner{}
	m.OwnerManifest = nil
	return EncodeTxnMeta(m)
}

func decodeOwnerMeta(b []byte) (TxnMeta, error) {
	if len(b) <= ownerMetaHeaderSize || len(b) > maxMarshaledCommandSize {
		return TxnMeta{}, errors.WithStack(ErrTxnInvalidMeta)
	}
	size := binary.BigEndian.Uint64(b[1+len(txnOwner{}):])
	rest := b[ownerMetaHeaderSize:]
	if size >= uint64(len(rest)) {
		return TxnMeta{}, errors.WithStack(ErrTxnInvalidMeta)
	}
	if rest[size] != txnMetaVersionV1 && rest[size] != txnMetaVersionV3 {
		return TxnMeta{}, errors.WithStack(ErrTxnInvalidMeta)
	}
	m, err := DecodeTxnMeta(rest[size:])
	if err != nil {
		return TxnMeta{}, errors.Join(ErrTxnInvalidMeta, err)
	}
	copy(m.Owner[:], b[1:])
	if size != 0 {
		m.OwnerManifest = bytes.Clone(rest[:size])
	}
	if !bytes.Equal(encodeOwnerMeta(m), b) {
		return TxnMeta{}, errors.WithStack(ErrTxnInvalidMeta)
	}
	return m, nil
}
