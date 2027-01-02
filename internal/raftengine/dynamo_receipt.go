package raftengine

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
)

// These reserved plaintext opcodes halt earlier FSMs. An activation is a
// group ID followed by the digest of the native configuration cut.
const (
	DynamoReceiptActivationFrame = "\x06DDA\x01"
	DynamoItemFrame              = "\x06DDI\x01"
	dynamoGroupIDBytes           = 8
)

func IsDynamoReceiptFrame(data []byte) bool {
	return bytes.HasPrefix(data, []byte("\x06DD"))
}

func IsDynamoItemFrame(data []byte) bool {
	return bytes.HasPrefix(data, []byte(DynamoItemFrame))
}

func DynamoReceiptActivationGroup(data []byte) (uint64, bool) {
	return activationGroup(data, DynamoReceiptActivationFrame)
}

func activationGroup(data []byte, prefix string) (uint64, bool) {
	if len(data) != len(prefix)+dynamoGroupIDBytes+sha256.Size ||
		!bytes.HasPrefix(data, []byte(prefix)) {
		return 0, false
	}
	group := binary.BigEndian.Uint64(data[len(prefix):])
	return group, group != 0
}

const (
	TxnOwnerActivationFrame = "\x06TOA\x01"
	TxnOwnerFrame           = "\x06TOP\x01"
)

func IsTxnOwnerProtocol(data []byte) bool { return bytes.HasPrefix(data, []byte("\x06TO")) }
func IsTxnOwnerFrame(data []byte) bool    { return bytes.HasPrefix(data, []byte(TxnOwnerFrame)) }
func TxnOwnerActivationGroup(data []byte) (uint64, bool) {
	return activationGroup(data, TxnOwnerActivationFrame)
}
