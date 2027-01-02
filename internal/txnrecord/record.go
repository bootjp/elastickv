// Package txnrecord defines the on-disk owner suffix shared by the
// transaction FSM, storage retirement and the offline backup auditor.
package txnrecord

import (
	"crypto/sha256"
	"encoding/binary"
)

// Owner is the commitment to one attempt and all of its participants.
// The zero value is reserved for a record written before enrollment.
type Owner [sha256.Size]byte

const (
	legacy     = 1
	owned      = 2
	commitSize = 9
)

// WithOwner consumes a freshly encoded V1 lock or decision.
func WithOwner(record []byte, owner Owner) []byte {
	if owner == (Owner{}) {
		return record
	}
	record[0] = owned
	return append(record, owner[:]...)
}

// Split returns the record without the suffix, retaining its version byte.
// The caller must validate the exact remaining shape for its record type.
func Split(data []byte) ([]byte, Owner, bool) {
	var owner Owner
	switch {
	case len(data) > 0 && data[0] == legacy:
		return data, owner, true
	case len(data) > len(owner) && data[0] == owned:
		end := len(data) - len(owner)
		copy(owner[:], data[end:])
		return data[:end], owner, owner != (Owner{})
	default:
		return nil, owner, false
	}
}

// Decision parses an exact primary commit or rollback. The caller owns
// validation against the snapshot and MVCC key timestamps.
func Decision(data []byte, commit bool) (uint64, Owner, bool) {
	body, owner, ok := Split(data)
	if !commit {
		return 0, owner, ok && len(body) == 1
	}
	if !ok || len(body) != commitSize {
		return 0, Owner{}, false
	}
	ts := binary.BigEndian.Uint64(body[1:])
	return ts, owner, ts != 0
}
