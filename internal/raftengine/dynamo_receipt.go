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
	if len(data) != len(DynamoReceiptActivationFrame)+dynamoGroupIDBytes+sha256.Size ||
		!bytes.HasPrefix(data, []byte(DynamoReceiptActivationFrame)) {
		return 0, false
	}
	group := binary.BigEndian.Uint64(data[len(DynamoReceiptActivationFrame):])
	return group, group != 0
}
