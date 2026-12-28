package adapter

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // AWS SQS ETag specifies MD5; not used as a cryptographic primitive.
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/xml"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	json "github.com/goccy/go-json"
	"google.golang.org/grpc/status"
)

// Message-keyspace prefixes. The data record holds the message body and
// state; the visibility index is a separate, visible_at-sorted key family
// so ReceiveMessage can find the next visible message with a single bounded
// prefix scan.
const (
	SqsMsgDataPrefix = "!sqs|msg|data|"
	SqsMsgVisPrefix  = "!sqs|msg|vis|"
)

const (
	sqsMessageIDBytes             = 16
	sqsReceiptTokenBytes          = 16
	sqsReceiveDefaultMaxMessages  = 1
	sqsReceiveHardMaxMessages     = 10
	sqsReceiveScanOverfetchFactor = 2
	sqsChangeVisibilityMaxSeconds = sqsMaxVisibilityTimeoutSeconds
	sqsVisScanPageLimit           = 1024
	// sqsLongPollInterval is how often the poll loop re-scans the
	// visibility index when no messages were deliverable on the first
	// scan. 200 ms is small enough that a ~20 s WaitTimeSeconds still
	// has <1% tail-latency overhead, large enough that an empty queue
	// does not spin.
	sqsLongPollInterval = 200 * time.Millisecond
	// sqsReceiptHandleVersion1 is the version byte for the legacy
	// (single-partition) receipt-handle layout — pre-PR-5 handles
	// and post-PR-5 handles for queues with PartitionCount <= 1.
	// Bumped when the on-wire handle format changes so old handles
	// fail to decode loudly.
	sqsReceiptHandleVersion1 = byte(0x01)
	// sqsReceiptHandleVersion2 is the version byte for partitioned
	// FIFO handles (PartitionCount > 1). v2 carries the partition
	// index so DeleteMessage / ChangeMessageVisibility can dispatch
	// to the right partition's keyspace without re-running the
	// partitionFor hash. The version byte discriminates: a v1 handle
	// against a partitioned queue is rejected, a v2 handle against
	// a non-partitioned queue is rejected — both with
	// ReceiptHandleIsInvalid. Enforcement of the cross-version
	// rejection contract is wired by Phase 3.D PR 5b together with
	// the gate-and-lift; this scaffold PR adds the codec only.
	sqsReceiptHandleVersion2 = byte(0x02)
	// Byte sizes used when pre-sizing key buffers. The exact value is not
	// critical; it only avoids one append growth for typical queue/ID
	// lengths.
	sqsKeyCapSmall = 32
	sqsKeyCapLarge = 64
	// Conversion factors for SQS second-granularity inputs.
	sqsMillisPerSecond = 1000
)

// AWS error codes specific to message operations.
const (
	sqsErrReceiptHandleInvalid = "ReceiptHandleIsInvalid"
	sqsErrInvalidReceiptHandle = "InvalidReceiptHandle"
	sqsErrMessageTooLong       = "InvalidParameterValue"
	sqsErrMessageNotInflight   = "MessageNotInflight"

	sqsErrMsgReceiptHandleUnparseable = "receipt handle is not parseable"
)

// sqsMessageAttributeValue is the AWS-shaped MessageAttribute payload.
// We accept the same JSON shape AWS SDKs send: DataType (required),
// plus exactly one of StringValue or BinaryValue depending on the
// declared type. BinaryValue is base64 on the wire and []byte in
// memory; Go's json package handles the base64 conversion.
type sqsMessageAttributeValue struct {
	DataType    string `json:"DataType"`
	StringValue string `json:"StringValue,omitempty"`
	BinaryValue []byte `json:"BinaryValue,omitempty"`
}

// sqsMessageRecord mirrors !sqs|msg|data|... on disk. Visibility state
// (VisibleAtMillis, CurrentReceiptToken, ReceiveCount) lives here rather
// than in a side-record so a single OCC transaction can rotate it.
type sqsMessageRecord struct {
	MessageID              string                              `json:"message_id"`
	Body                   []byte                              `json:"body"`
	MD5OfBody              string                              `json:"md5_of_body"`
	MD5OfMessageAttributes string                              `json:"md5_of_message_attributes,omitempty"`
	MessageAttributes      map[string]sqsMessageAttributeValue `json:"message_attributes,omitempty"`
	SenderID               string                              `json:"sender_id,omitempty"`
	SendTimestampMillis    int64                               `json:"send_timestamp_millis"`
	AvailableAtMillis      int64                               `json:"available_at_millis"`
	VisibleAtMillis        int64                               `json:"visible_at_millis"`
	ReceiveCount           int64                               `json:"receive_count"`
	FirstReceiveMillis     int64                               `json:"first_receive_millis,omitempty"`
	ReceiptStartMillis     int64                               `json:"receipt_start_millis,omitempty"`
	CurrentReceiptToken    []byte                              `json:"current_receipt_token"`
	QueueGeneration        uint64                              `json:"queue_generation"`
	MessageGroupId         string                              `json:"message_group_id,omitempty"`
	MessageDeduplicationId string                              `json:"message_deduplication_id,omitempty"`
	// SequenceNumber is the per-queue strict-order counter assigned at
	// FIFO send time. AWS surfaces it on the SendMessage response and on
	// every ReceiveMessage; ordering across messages with different
	// MessageGroupId is undefined, but within a group the consumer sees
	// monotonically increasing sequence numbers.
	SequenceNumber uint64 `json:"sequence_number,omitempty"`
	// DeadLetterSourceArn is set on records that arrived in this queue
	// via DLQ redrive. AWS surfaces it on the DLQ-side ReceiveMessage so
	// consumers can correlate moved messages back to their origin.
	DeadLetterSourceArn string `json:"dead_letter_source_arn,omitempty"`
}

var storedSQSMsgPrefix = []byte{0x00, 'S', 'M', 0x01}

func encodeSQSMessageRecord(m *sqsMessageRecord) ([]byte, error) {
	body, err := json.Marshal(m)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	out := make([]byte, 0, len(storedSQSMsgPrefix)+len(body))
	out = append(out, storedSQSMsgPrefix...)
	out = append(out, body...)
	return out, nil
}

func decodeSQSMessageRecord(b []byte) (*sqsMessageRecord, error) {
	if !bytes.HasPrefix(b, storedSQSMsgPrefix) {
		return nil, errors.New("unrecognized sqs message format")
	}
	var m sqsMessageRecord
	if err := json.Unmarshal(b[len(storedSQSMsgPrefix):], &m); err != nil {
		return nil, errors.WithStack(err)
	}
	return &m, nil
}

// ------------------------ key helpers ------------------------

func sqsMsgDataKey(queueName string, gen uint64, messageID string) []byte {
	buf := make([]byte, 0, len(SqsMsgDataPrefix)+sqsKeyCapLarge)
	buf = append(buf, SqsMsgDataPrefix...)
	buf = append(buf, encodeSQSSegment(queueName)...)
	buf = appendU64(buf, gen)
	buf = append(buf, encodeSQSSegment(messageID)...)
	return buf
}

func sqsMsgVisKey(queueName string, gen uint64, visibleAtMillis int64, messageID string) []byte {
	buf := make([]byte, 0, len(SqsMsgVisPrefix)+sqsKeyCapLarge)
	buf = append(buf, SqsMsgVisPrefix...)
	buf = append(buf, encodeSQSSegment(queueName)...)
	buf = appendU64(buf, gen)
	buf = appendU64(buf, uint64MaxZero(visibleAtMillis))
	buf = append(buf, encodeSQSSegment(messageID)...)
	return buf
}

func sqsMsgVisPrefixForQueue(queueName string, gen uint64) []byte {
	buf := make([]byte, 0, len(SqsMsgVisPrefix)+sqsKeyCapSmall)
	buf = append(buf, SqsMsgVisPrefix...)
	buf = append(buf, encodeSQSSegment(queueName)...)
	buf = appendU64(buf, gen)
	return buf
}

// uint64MaxZero clamps negative int64 (which never happens for wall-clock
// timestamps but would silently overflow under uint64() cast) to zero.
func uint64MaxZero(v int64) uint64 {
	if v < 0 {
		return 0
	}
	return uint64(v)
}

func appendU64(dst []byte, v uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	return append(dst, buf[:]...)
}

func encodedU64(v uint64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	return buf[:]
}

func zeroU64() []byte {
	var buf [8]byte
	return buf[:]
}

// ------------------------ message id + receipt handle ------------------------

func newMessageIDHex() (string, error) {
	var buf [sqsMessageIDBytes]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", errors.WithStack(err)
	}
	return hex.EncodeToString(buf[:]), nil
}

func newReceiptToken() ([]byte, error) {
	buf := make([]byte, sqsReceiptTokenBytes)
	if _, err := rand.Read(buf); err != nil {
		return nil, errors.WithStack(err)
	}
	return buf, nil
}

// Per-field byte offsets and total sizes for the v1 / v2 receipt
// handle layouts. Named constants so a future field-shape change
// touches the offsets in one place instead of scattering numeric
// arithmetic through encoders / decoders. Keep this aligned with
// the table in encodeReceiptHandle / encodeReceiptHandleV2 doc
// comments — the on-wire format is operator-visible.
const (
	// v1 layout: [version][queue_gen][message_id][receipt_token].
	sqsReceiptHandleV1VersionOffset = 0
	sqsReceiptHandleV1GenOffset     = sqsReceiptHandleV1VersionOffset + 1
	sqsReceiptHandleV1IDOffset      = sqsReceiptHandleV1GenOffset + 8
	sqsReceiptHandleV1TokenOffset   = sqsReceiptHandleV1IDOffset + sqsMessageIDBytes
	sqsReceiptHandleV1Size          = sqsReceiptHandleV1TokenOffset + sqsReceiptTokenBytes

	// v2 layout: [version][partition][queue_gen][message_id][receipt_token].
	sqsReceiptHandleV2VersionOffset   = 0
	sqsReceiptHandleV2PartitionOffset = sqsReceiptHandleV2VersionOffset + 1
	sqsReceiptHandleV2GenOffset       = sqsReceiptHandleV2PartitionOffset + 4
	sqsReceiptHandleV2IDOffset        = sqsReceiptHandleV2GenOffset + 8
	sqsReceiptHandleV2TokenOffset     = sqsReceiptHandleV2IDOffset + sqsMessageIDBytes
	sqsReceiptHandleV2Size            = sqsReceiptHandleV2TokenOffset + sqsReceiptTokenBytes
)

// encodeReceiptHandle packs (queue_gen, message_id, receipt_token) into
// a single opaque v1 blob. Used by SendMessage on a NON-partitioned
// FIFO queue and on Standard queues. Format:
//
//	[ 0 ]    byte version = 0x01
//	[ 1..9 ] uint64 queue_gen (BE)
//	[ 9..25 ] 16 bytes message_id (raw bytes from hex decode)
//	[ 25..41 ] 16 bytes receipt_token
//
// The result is base64-urlsafe (no padding) so it passes through
// JSON and HTTP query parameters untouched.
func encodeReceiptHandle(queueGen uint64, messageIDHex string, receiptToken []byte) (string, error) {
	if len(receiptToken) != sqsReceiptTokenBytes {
		return "", errors.New("receipt token has wrong length")
	}
	idBytes, err := hex.DecodeString(messageIDHex)
	if err != nil || len(idBytes) != sqsMessageIDBytes {
		return "", errors.New("message id has wrong format")
	}
	buf := make([]byte, 0, sqsReceiptHandleV1Size)
	buf = append(buf, sqsReceiptHandleVersion1)
	buf = appendU64(buf, queueGen)
	buf = append(buf, idBytes...)
	buf = append(buf, receiptToken...)
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

// encodeReceiptHandleV2 packs (partition, queue_gen, message_id,
// receipt_token) for partitioned FIFO queues. Used by SendMessage
// on a partitioned queue (PartitionCount > 1). Format:
//
//	[ 0 ]      byte version = 0x02
//	[ 1..5 ]   uint32 partition (BE)
//	[ 5..13 ]  uint64 queue_gen (BE)
//	[ 13..29 ] 16 bytes message_id
//	[ 29..45 ] 16 bytes receipt_token
//
// DeleteMessage / ChangeMessageVisibility use the partition field
// to route the operation to the right partition's keyspace
// without re-running partitionFor (the original MessageGroupId is
// not in the handle).
func encodeReceiptHandleV2(partition uint32, queueGen uint64, messageIDHex string, receiptToken []byte) (string, error) {
	if len(receiptToken) != sqsReceiptTokenBytes {
		return "", errors.New("receipt token has wrong length")
	}
	idBytes, err := hex.DecodeString(messageIDHex)
	if err != nil || len(idBytes) != sqsMessageIDBytes {
		return "", errors.New("message id has wrong format")
	}
	buf := make([]byte, 0, sqsReceiptHandleV2Size)
	buf = append(buf, sqsReceiptHandleVersion2)
	buf = appendU32(buf, partition)
	buf = appendU64(buf, queueGen)
	buf = append(buf, idBytes...)
	buf = append(buf, receiptToken...)
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

// decodedReceiptHandle is the parsed shape of a receipt handle.
// Version reports which on-wire format the handle was in:
//   - 0x01 (sqsReceiptHandleVersion1): legacy single-partition
//     handle. Partition is 0 by definition.
//   - 0x02 (sqsReceiptHandleVersion2): partitioned-FIFO handle.
//     Partition is the partition index the message was sent to.
//
// Callers that route by partition (DeleteMessage,
// ChangeMessageVisibility on a partitioned queue) MUST inspect
// Version before consulting Partition — a v1 handle's zero
// Partition is the LEGACY meaning ("single partition"), not
// "partition 0 of N". A queue's PartitionCount at the moment the
// caller acts must agree with the handle's version, or the
// dispatch is rejected with ReceiptHandleIsInvalid.
type decodedReceiptHandle struct {
	Version         byte
	Partition       uint32
	QueueGeneration uint64
	MessageIDHex    string
	ReceiptToken    []byte
}

// decodeReceiptHandle inspects the version byte to dispatch to
// the v1 or v2 layout. Length and version mismatches both surface
// as the same opaque error so a malicious caller cannot use the
// error message to probe the format.
func decodeReceiptHandle(raw string) (*decodedReceiptHandle, error) {
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(b) == 0 {
		return nil, errors.New("receipt handle length or version mismatch")
	}
	switch b[0] {
	case sqsReceiptHandleVersion1:
		return decodeReceiptHandleV1(b)
	case sqsReceiptHandleVersion2:
		return decodeReceiptHandleV2(b)
	default:
		return nil, errors.New("receipt handle length or version mismatch")
	}
}

func decodeReceiptHandleV1(b []byte) (*decodedReceiptHandle, error) {
	if len(b) != sqsReceiptHandleV1Size {
		return nil, errors.New("receipt handle length or version mismatch")
	}
	return &decodedReceiptHandle{
		Version:   sqsReceiptHandleVersion1,
		Partition: 0,
		QueueGeneration: binary.BigEndian.Uint64(
			b[sqsReceiptHandleV1GenOffset:sqsReceiptHandleV1IDOffset]),
		MessageIDHex: hex.EncodeToString(
			b[sqsReceiptHandleV1IDOffset:sqsReceiptHandleV1TokenOffset]),
		ReceiptToken: bytes.Clone(
			b[sqsReceiptHandleV1TokenOffset:sqsReceiptHandleV1Size]),
	}, nil
}

// decodeClientReceiptHandle is the public-API entry point for
// decoding a client-supplied receipt handle. It returns the parsed
// shape without validating the version against the target queue —
// PR 5a's blanket v2 rejection has been replaced with the queue-
// aware check in validateReceiptHandleVersion, which the meta-
// loading callers (loadMessageForDelete / loadAndVerifyMessage)
// invoke once they have the queue's PartitionCount in scope.
//
// Splitting decode from version validation lets DeleteMessage /
// ChangeMessageVisibility produce a single ReceiptHandleIsInvalid
// shape for both "garbled bytes" and "wrong version for this
// queue" without leaking which one happened — preserving the
// dormancy promise of PR 724 round 3 (no v2 wire-format
// probability from the public API) under the new contract.
//
// On partitioned queues (PartitionCount > 1) the cluster-wide
// htfifo capability gate (PR 5b-3) admits CreateQueue; v2 handles
// then reach validateReceiptHandleVersion through the meta load
// performed inside loadMessageForDelete / loadAndVerifyMessage,
// which checks the version against the queue's PartitionCount and
// rejects the v2-on-legacy and v1-on-partitioned mismatches with
// ReceiptHandleIsInvalid.
func decodeClientReceiptHandle(raw string) (*decodedReceiptHandle, error) {
	return decodeReceiptHandle(raw)
}

func decodeReceiptHandleV2(b []byte) (*decodedReceiptHandle, error) {
	if len(b) != sqsReceiptHandleV2Size {
		return nil, errors.New("receipt handle length or version mismatch")
	}
	return &decodedReceiptHandle{
		Version: sqsReceiptHandleVersion2,
		Partition: binary.BigEndian.Uint32(
			b[sqsReceiptHandleV2PartitionOffset:sqsReceiptHandleV2GenOffset]),
		QueueGeneration: binary.BigEndian.Uint64(
			b[sqsReceiptHandleV2GenOffset:sqsReceiptHandleV2IDOffset]),
		MessageIDHex: hex.EncodeToString(
			b[sqsReceiptHandleV2IDOffset:sqsReceiptHandleV2TokenOffset]),
		ReceiptToken: bytes.Clone(
			b[sqsReceiptHandleV2TokenOffset:sqsReceiptHandleV2Size]),
	}, nil
}

// ------------------------ input decoding ------------------------

type sqsSendMessageInput struct {
	QueueUrl               string                              `json:"QueueUrl"`
	MessageBody            string                              `json:"MessageBody"`
	DelaySeconds           *int64                              `json:"DelaySeconds,omitempty"`
	MessageAttributes      map[string]sqsMessageAttributeValue `json:"MessageAttributes,omitempty"`
	MessageGroupId         string                              `json:"MessageGroupId,omitempty"`
	MessageDeduplicationId string                              `json:"MessageDeduplicationId,omitempty"`
}

type sqsReceiveMessageInput struct {
	QueueUrl              string   `json:"QueueUrl"`
	MaxNumberOfMessages   *int     `json:"MaxNumberOfMessages,omitempty"`
	VisibilityTimeout     *int64   `json:"VisibilityTimeout,omitempty"`
	WaitTimeSeconds       *int64   `json:"WaitTimeSeconds,omitempty"`
	MessageAttributeNames []string `json:"MessageAttributeNames,omitempty"`
}

type sqsDeleteMessageInput struct {
	QueueUrl      string `json:"QueueUrl"`
	ReceiptHandle string `json:"ReceiptHandle"`
}

type sqsChangeVisibilityInput struct {
	QueueUrl          string `json:"QueueUrl"`
	ReceiptHandle     string `json:"ReceiptHandle"`
	VisibilityTimeout *int64 `json:"VisibilityTimeout"`
}

// ------------------------ handlers ------------------------

// prepareSendMessage decodes the SendMessage payload and resolves
// the queue name. Throttle charging happens after the meta load in
// validateSend so we don't pay an extra meta read just to discover
// throttling is off.
func (s *SQSServer) prepareSendMessage(w http.ResponseWriter, r *http.Request) (sqsSendMessageInput, string, bool) {
	var in sqsSendMessageInput
	if err := decodeSQSJSONInput(r, &in); err != nil {
		writeSQSErrorFromErr(w, err)
		return in, "", false
	}
	queueName, err := queueNameFromURL(in.QueueUrl)
	if err != nil {
		writeSQSErrorFromErr(w, err)
		return in, "", false
	}
	return in, queueName, true
}

// validateSend loads queue meta, runs the throttle charge against
// the loaded throttle config (no extra meta read), then validates
// message attributes / FIFO params and resolves the delay. Returns
// ok=false if any step has already written the error response.
//
// Throttle check sits AFTER the meta load (so we have the throttle
// config) and AFTER the QueueDoesNotExist branch (so a missing
// queue is reported as 400 QueueDoesNotExist, not as a Throttling
// 400 against a non-existent bucket). It still sits OUTSIDE the
// OCC transaction (§4.2): a rejected request never reaches the
// coordinator.
func (s *SQSServer) validateSend(w http.ResponseWriter, r *http.Request, queueName string, in sqsSendMessageInput) (*sqsQueueMeta, kv.ReadTimestamp, int64, bool) {
	throttleEpoch := s.throttle.queueEpoch(queueName)
	meta, readTimestamp, apiErr := s.loadQueueMetaForSend(r.Context(), queueName, []byte(in.MessageBody))
	if apiErr != nil {
		writeSQSErrorFromErr(w, apiErr)
		return nil, kv.ReadTimestamp{}, 0, false
	}
	if !s.chargeQueueWithThrottle(w, queueName, bucketActionSend, 1, meta.Throttle, meta.Incarnation, throttleEpoch) {
		return nil, kv.ReadTimestamp{}, 0, false
	}
	if apiErr := validateMessageAttributes(in.MessageAttributes); apiErr != nil {
		writeSQSErrorFromErr(w, apiErr)
		return nil, kv.ReadTimestamp{}, 0, false
	}
	if apiErr := validateSendFIFOParams(meta, in); apiErr != nil {
		writeSQSErrorFromErr(w, apiErr)
		return nil, kv.ReadTimestamp{}, 0, false
	}
	delay, apiErr := resolveSendDelay(meta, in.DelaySeconds)
	if apiErr != nil {
		writeSQSErrorFromErr(w, apiErr)
		return nil, kv.ReadTimestamp{}, 0, false
	}
	return meta, readTimestamp, delay, true
}

func (s *SQSServer) sendMessage(w http.ResponseWriter, r *http.Request) {
	in, queueName, ok := s.prepareSendMessage(w, r)
	if !ok {
		return
	}
	meta, readTimestamp, delay, ok := s.validateSend(w, r, queueName, in)
	if !ok {
		return
	}
	readTS := readTimestamp.Timestamp()
	if meta.IsFIFO {
		s.sendMessageFifoLoop(w, r, queueName, meta, in, delay, readTS)
		return
	}

	rec, recordBytes, apiErr := buildSendRecord(meta, in, delay)
	if apiErr != nil {
		writeSQSErrorFromErr(w, apiErr)
		return
	}

	// Standard queues never have PartitionCount > 1 (the cross-
	// attribute validator rejects it), so partition is always 0
	// here and the dispatch helpers route to the legacy keyspace
	// — byte-identical to the pre-PR-5b output.
	const partition uint32 = 0
	dataKey := sqsMsgDataKeyDispatch(meta, queueName, partition, meta.Generation, rec.MessageID)
	visKey := sqsMsgVisKeyDispatch(meta, queueName, partition, meta.Generation, rec.AvailableAtMillis, rec.MessageID)
	byAgeKey := sqsMsgByAgeKeyDispatch(meta, queueName, partition, meta.Generation, rec.SendTimestampMillis, rec.MessageID)
	metaKey := sqsQueueMetaKey(queueName)
	genKey := sqsQueueGenKey(queueName)
	// StartTS + ReadKeys fence against a concurrent DeleteQueue /
	// PurgeQueue / SetQueueAttributes that commits between our meta
	// read and this dispatch. Without the fence, a DeleteQueue that
	// bumps the generation would land first, and this send would then
	// commit under the old generation — silently storing a message
	// that is no longer reachable via routing (acknowledged loss).
	// ErrWriteConflict surfaces via writeSQSErrorFromErr so clients
	// retry against the current queue state.
	req := &kv.OperationGroup[kv.OP]{
		IsTxn:    true,
		StartTS:  readTS,
		ReadKeys: [][]byte{metaKey, genKey},
		Elems: []*kv.Elem[kv.OP]{
			{Op: kv.Put, Key: dataKey, Value: recordBytes},
			{Op: kv.Put, Key: visKey, Value: []byte(rec.MessageID)},
			{Op: kv.Put, Key: byAgeKey, Value: []byte(rec.MessageID)},
		},
	}
	dispatchCtx := readTimestamp.WithDispatchVoucher(r.Context())
	if err := s.dispatchSQSMutation(dispatchCtx, req); err != nil {
		writeSQSErrorFromErr(w, err)
		return
	}

	writeSQSJSON(w, &sqsSendMessageResult{
		MessageID:              rec.MessageID,
		MD5OfMessageBody:       rec.MD5OfBody,
		MD5OfMessageAttributes: md5OfAttributesHex(in.MessageAttributes),
	})
}

// Single sends include an empty attribute digest in JSON but omit it in Query XML.
type sqsSendMessageResult struct {
	XMLName                xml.Name `json:"-" xml:"SendMessageResult"`
	MessageID              string   `json:"MessageId" xml:"MessageId"`
	MD5OfMessageBody       string   `json:"MD5OfMessageBody" xml:"MD5OfMessageBody"`
	MD5OfMessageAttributes string   `json:"MD5OfMessageAttributes" xml:"MD5OfMessageAttributes,omitempty"`
	SequenceNumber         string   `json:"SequenceNumber,omitempty" xml:"SequenceNumber,omitempty"`
}

func (s *SQSServer) sendMessageCore(ctx context.Context, queueName string, in sqsSendMessageInput) (*sqsSendMessageResult, error) {
	throttleEpoch := s.throttle.queueEpoch(queueName)
	meta, readTimestamp, apiErr := s.loadQueueMetaForSend(ctx, queueName, []byte(in.MessageBody))
	if apiErr != nil {
		return nil, apiErr
	}
	readTS := readTimestamp.Timestamp()
	if err := s.chargeQueueWithThrottleErr(queueName, bucketActionSend, 1, meta.Throttle, meta.Incarnation, throttleEpoch); err != nil {
		return nil, err
	}
	if apiErr := validateMessageAttributes(in.MessageAttributes); apiErr != nil {
		return nil, apiErr
	}
	if apiErr := validateSendFIFOParams(meta, in); apiErr != nil {
		return nil, apiErr
	}
	delay, apiErr := resolveSendDelay(meta, in.DelaySeconds)
	if apiErr != nil {
		return nil, apiErr
	}
	if meta.IsFIFO {
		return s.runFifoSendWithRetry(ctx, queueName, in)
	}

	rec, recordBytes, apiErr := buildSendRecord(meta, in, delay)
	if apiErr != nil {
		return nil, apiErr
	}
	const partition uint32 = 0
	dataKey := sqsMsgDataKeyDispatch(meta, queueName, partition, meta.Generation, rec.MessageID)
	visKey := sqsMsgVisKeyDispatch(meta, queueName, partition, meta.Generation, rec.AvailableAtMillis, rec.MessageID)
	byAgeKey := sqsMsgByAgeKeyDispatch(meta, queueName, partition, meta.Generation, rec.SendTimestampMillis, rec.MessageID)
	req := &kv.OperationGroup[kv.OP]{
		IsTxn:    true,
		StartTS:  readTS,
		ReadKeys: [][]byte{sqsQueueMetaKey(queueName), sqsQueueGenKey(queueName)},
		Elems: []*kv.Elem[kv.OP]{
			{Op: kv.Put, Key: dataKey, Value: recordBytes},
			{Op: kv.Put, Key: visKey, Value: []byte(rec.MessageID)},
			{Op: kv.Put, Key: byAgeKey, Value: []byte(rec.MessageID)},
		},
	}
	dispatchCtx := readTimestamp.WithDispatchVoucher(ctx)
	if err := s.dispatchSQSMutation(dispatchCtx, req); err != nil {
		return nil, errors.WithStack(err)
	}
	return &sqsSendMessageResult{
		MessageID:              rec.MessageID,
		MD5OfMessageBody:       rec.MD5OfBody,
		MD5OfMessageAttributes: md5OfAttributesHex(in.MessageAttributes),
	}, nil
}

// sendMessageFifoLoop runs the dedup-aware OCC send for FIFO queues
// under the standard retry budget. Stamping the dedup record + new
// sequence number happens inside one transaction so a concurrent send
// either observes the dedup hit or loses the OCC race. The actual
// retry loop and per-attempt meta / dedup / delay re-derivation live
// in runFifoSendWithRetry.
func (s *SQSServer) sendMessageFifoLoop(w http.ResponseWriter, r *http.Request, queueName string, _ *sqsQueueMeta, in sqsSendMessageInput, _ int64, _ uint64) {
	resp, err := s.runFifoSendWithRetry(r.Context(), queueName, in)
	if err != nil {
		writeSQSErrorFromErr(w, err)
		return
	}
	writeSQSJSON(w, resp)
}

// loadQueueMetaForSend reads the queue metadata and body-size-gates the
// send. Returns the snapshot read timestamp alongside the metadata so
// the caller can pin its OCC dispatch to it; without that fence a
// concurrent DeleteQueue / PurgeQueue could slip in between our read
// and the write, storing a message under a dead generation.
func (s *SQSServer) loadQueueMetaForSend(ctx context.Context, queueName string, body []byte) (*sqsQueueMeta, kv.ReadTimestamp, error) {
	readTimestamp, err := s.beginTxnReadTimestamp(ctx, "sqs send message: begin read timestamp")
	if err != nil {
		return nil, kv.ReadTimestamp{}, errors.WithStack(err)
	}
	readTS := readTimestamp.Timestamp()
	meta, exists, err := s.loadQueueMetaAt(ctx, queueName, readTS)
	if err != nil {
		return nil, readTimestamp, errors.WithStack(err)
	}
	if !exists {
		return nil, readTimestamp, newSQSAPIError(http.StatusBadRequest, sqsErrQueueDoesNotExist, "queue does not exist")
	}
	if err := checkFifoDelayReady(meta); err != nil {
		return nil, readTimestamp, err
	}
	// AWS rejects SendMessage when MessageBody is empty (InvalidParameterValue
	// "Message body cannot be empty"). Silently enqueuing a zero-length
	// message would let producer bugs (missing serialization, a forgotten
	// body parameter) land in the queue where they later look like real
	// messages to consumers.
	if len(body) == 0 {
		return nil, readTimestamp, newSQSAPIError(http.StatusBadRequest, sqsErrValidation, "MessageBody is required")
	}
	if int64(len(body)) > meta.MaximumMessageSize {
		return nil, readTimestamp, newSQSAPIError(http.StatusBadRequest, sqsErrMessageTooLong, "message body exceeds MaximumMessageSize")
	}
	return meta, readTimestamp, nil
}

// validateSendFIFOParams enforces the AWS-compatible rules around
// MessageGroupId and MessageDeduplicationId:
//
//   - FIFO queues REQUIRE MessageGroupId on every send.
//   - FIFO queues without ContentBasedDeduplication REQUIRE
//     MessageDeduplicationId as well.
//   - Standard queues REJECT both fields — accepting them silently
//     would let misbehaving clients think they are getting FIFO
//     semantics.
//   - FIFO queues REJECT per-message DelaySeconds (already handled in
//     resolveSendDelay below, but we also short-circuit it here so the
//     error ordering matches AWS).
//
// Note: Milestone 1 does not yet enforce the per-group ordering /
// dedup invariants — the queue type gate is still useful so clients
// get the right AWS error shape, and the persisted MessageGroupId /
// MessageDeduplicationId fields are there for Milestone 2's group-
// lock implementation.
func validateSendFIFOParams(meta *sqsQueueMeta, in sqsSendMessageInput) error {
	if meta.IsFIFO {
		if in.MessageGroupId == "" {
			return newSQSAPIError(http.StatusBadRequest, sqsErrMissingParameter, "FIFO queue requires MessageGroupId")
		}
		if !meta.ContentBasedDedup && in.MessageDeduplicationId == "" {
			return newSQSAPIError(http.StatusBadRequest, sqsErrMissingParameter, "FIFO queue without ContentBasedDeduplication requires MessageDeduplicationId")
		}
		if in.DelaySeconds != nil {
			return newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue, "FIFO queue does not accept per-message DelaySeconds")
		}
		return nil
	}
	// Standard queue: both FIFO-only fields must be empty.
	if in.MessageGroupId != "" {
		return newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue, "MessageGroupId is only valid on FIFO queues")
	}
	if in.MessageDeduplicationId != "" {
		return newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue, "MessageDeduplicationId is only valid on FIFO queues")
	}
	return nil
}

func resolveSendDelay(meta *sqsQueueMeta, requested *int64) (int64, error) {
	delay := meta.DelaySeconds
	if requested == nil {
		return delay, nil
	}
	if *requested < 0 || *requested > sqsMaxDelaySeconds {
		return 0, newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue, "DelaySeconds out of range")
	}
	return *requested, nil
}

// sqsSendIdentity is the per-message identity that MUST stay stable across a
// retry loop. Every field feeds the message's storage keys: the data key via
// MessageID; the vis key via AvailableAtMillis; the by-age key via
// SendTimestampMillis. If they were re-minted on every retry attempt, a
// committed-but-conflicted attempt under leader churn plus the recomputed retry
// would land at two different key sets, double-sending the message (the
// :duplicate-elements class fixed for DynamoDB in PR #920).
//
// AvailableAtMillis (= sendTs + resolved delay) is captured here too, NOT
// recomputed per attempt: otherwise a SetQueueAttributes that changes the
// queue's DelaySeconds between a committed-but-conflicted attempt and its retry
// would shift the vis key and leave the first attempt's vis entry orphaned
// (codex P2 on PR #923) — a stale visibility index entry that can redeliver the
// message. The batch send path lazily mints one identity per entry on its first
// standard-path attempt and reuses it on every retry, so the keys are stable.
type sqsSendIdentity struct {
	messageID         string
	token             []byte
	sendTsMillis      int64
	availableAtMillis int64
}

// newSendIdentity mints a fresh stable identity for the given resolved delay.
// Single-message sends call this inline via buildSendRecord (they have no
// in-process retry, so a self-inflicted conflict surfaces to the client as a
// normal at-least-once SDK retry); the batch path mints once per entry and
// reuses across its retry loop.
func newSendIdentity(delay int64) (sqsSendIdentity, error) {
	messageID, err := newMessageIDHex()
	if err != nil {
		return sqsSendIdentity{}, errors.WithStack(err)
	}
	token, err := newReceiptToken()
	if err != nil {
		return sqsSendIdentity{}, errors.WithStack(err)
	}
	now := time.Now().UnixMilli()
	return sqsSendIdentity{
		messageID:         messageID,
		token:             token,
		sendTsMillis:      now,
		availableAtMillis: now + delay*sqsMillisPerSecond,
	}, nil
}

func buildSendRecord(meta *sqsQueueMeta, in sqsSendMessageInput, delay int64) (*sqsMessageRecord, []byte, error) {
	id, err := newSendIdentity(delay)
	if err != nil {
		return nil, nil, err
	}
	return buildSendRecordWithIdentity(meta, in, id)
}

// buildSendRecordWithIdentity builds the message record from a caller-supplied
// stable identity (MessageID + token + timestamps) instead of minting a fresh
// one. The record value embeds the current meta.Generation, so callers re-invoke
// this per retry attempt with the freshly-read generation while keeping the
// identity fixed — the keys stay stable for a given generation (idempotent
// overwrite under leader churn) and follow the generation if a concurrent
// DeleteQueue/PurgeQueue bumps it.
func buildSendRecordWithIdentity(meta *sqsQueueMeta, in sqsSendMessageInput, id sqsSendIdentity) (*sqsMessageRecord, []byte, error) {
	body := []byte(in.MessageBody)
	rec := &sqsMessageRecord{
		MessageID:              id.messageID,
		Body:                   body,
		MD5OfBody:              sqsMD5Hex(body),
		MD5OfMessageAttributes: md5OfAttributesHex(in.MessageAttributes),
		MessageAttributes:      in.MessageAttributes,
		SendTimestampMillis:    id.sendTsMillis,
		AvailableAtMillis:      id.availableAtMillis,
		VisibleAtMillis:        id.availableAtMillis,
		CurrentReceiptToken:    id.token,
		QueueGeneration:        meta.Generation,
		MessageGroupId:         in.MessageGroupId,
		MessageDeduplicationId: in.MessageDeduplicationId,
	}
	recordBytes, err := encodeSQSMessageRecord(rec)
	if err != nil {
		return nil, nil, errors.WithStack(err)
	}
	return rec, recordBytes, nil
}

//nolint:cyclop // AWS ReceiveMessage branches on per-message eligibility; splitting further just moves the branching around.
func (s *SQSServer) receiveMessage(w http.ResponseWriter, r *http.Request) {
	started := time.Now().UnixMilli()
	var in sqsReceiveMessageInput
	if err := decodeSQSJSONInput(r, &in); err != nil {
		writeSQSErrorFromErr(w, err)
		return
	}
	queueName, err := queueNameFromURL(in.QueueUrl)
	if err != nil {
		writeSQSErrorFromErr(w, err)
		return
	}
	ctx := r.Context()

	// Use LeaseRead to fence this scan against a leader that silently lost
	// quorum mid-request. When the lease is warm this is a local
	// wall-clock compare; when it is cold it falls back to a full
	// LinearizableRead.
	if _, err := kv.LeaseReadThrough(s.coordinator, ctx); err != nil {
		writeSQSErrorFromErr(w, err)
		return
	}

	throttleEpoch := s.throttle.queueEpoch(queueName)
	meta, exists, err := s.loadReceiveQueueMeta(ctx, queueName)
	if err != nil {
		writeSQSErrorFromErr(w, err)
		return
	}
	if !exists {
		writeSQSError(w, http.StatusBadRequest, sqsErrQueueDoesNotExist, "queue does not exist")
		return
	}
	// Throttle check uses the loaded meta's throttle config so we
	// don't pay an extra meta read just to discover throttling is
	// off. Sits AFTER the QueueDoesNotExist branch — a missing queue
	// should not consume a Recv token.
	if !s.chargeQueueWithThrottle(w, queueName, bucketActionReceive, 1, meta.Throttle, meta.Incarnation, throttleEpoch) {
		return
	}
	max, maxErr := resolveReceiveMaxMessages(in.MaxNumberOfMessages)
	if maxErr != nil {
		writeSQSErrorFromErr(w, maxErr)
		return
	}
	visibilityTimeout := meta.VisibilityTimeoutSeconds
	if in.VisibilityTimeout != nil {
		if *in.VisibilityTimeout < 0 || *in.VisibilityTimeout > sqsChangeVisibilityMaxSeconds {
			writeSQSError(w, http.StatusBadRequest, sqsErrInvalidAttributeValue, "VisibilityTimeout out of range")
			return
		}
		visibilityTimeout = *in.VisibilityTimeout
	}
	waitSeconds, waitErr := resolveReceiveWaitSeconds(in.WaitTimeSeconds, meta.ReceiveMessageWaitSeconds)
	if waitErr != nil {
		writeSQSErrorFromErr(w, waitErr)
		return
	}

	opts := sqsReceiveOptions{
		RequestStartMillis:    started,
		Max:                   max,
		VisibilityTimeout:     visibilityTimeout,
		WaitSeconds:           waitSeconds,
		MessageAttributeNames: in.MessageAttributeNames,
	}
	delivered, err := s.longPollReceive(ctx, queueName, opts)
	if err != nil {
		writeSQSErrorFromErr(w, err)
		return
	}
	writeSQSJSON(w, map[string]any{"Messages": delivered})
}

// Receive preflight copies queue settings; its MVCC snapshot is no longer
// needed while the request waits for messages.
func (s *SQSServer) loadReceiveQueueMeta(ctx context.Context, queueName string) (*sqsQueueMeta, bool, error) {
	request := s.newReadRequest(ctx)
	defer request.Close()
	ctx = request.Context()
	ts, err := s.snapshotReadTS(ctx)
	if err != nil {
		return nil, false, err
	}
	return s.loadQueueMetaAt(ctx, queueName, ts)
}

type sqsReceivedMessage struct {
	MessageID              string                              `json:"MessageId"`
	ReceiptHandle          string                              `json:"ReceiptHandle"`
	Body                   string                              `json:"Body"`
	MD5OfBody              string                              `json:"MD5OfBody"`
	Attributes             map[string]string                   `json:"Attributes"`
	MessageAttributes      map[string]sqsMessageAttributeValue `json:"MessageAttributes,omitempty"`
	MD5OfMessageAttributes string                              `json:"MD5OfMessageAttributes,omitempty"`
}

func (s *SQSServer) receiveMessageCore(ctx context.Context, queueName string, in sqsReceiveMessageInput) ([]*sqsReceivedMessage, error) {
	started := time.Now().UnixMilli()
	throttleEpoch := s.throttle.queueEpoch(queueName)
	meta, exists, err := s.loadReceiveQueueMeta(ctx, queueName)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, newSQSAPIError(http.StatusBadRequest, sqsErrQueueDoesNotExist, "queue does not exist")
	}
	if err := s.chargeQueueWithThrottleErr(queueName, bucketActionReceive, 1, meta.Throttle, meta.Incarnation, throttleEpoch); err != nil {
		return nil, err
	}
	max, maxErr := resolveReceiveMaxMessages(in.MaxNumberOfMessages)
	if maxErr != nil {
		return nil, maxErr
	}
	visibilityTimeout := meta.VisibilityTimeoutSeconds
	if in.VisibilityTimeout != nil {
		if *in.VisibilityTimeout < 0 || *in.VisibilityTimeout > sqsChangeVisibilityMaxSeconds {
			return nil, newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue, "VisibilityTimeout out of range")
		}
		visibilityTimeout = *in.VisibilityTimeout
	}
	waitSeconds, waitErr := resolveReceiveWaitSeconds(in.WaitTimeSeconds, meta.ReceiveMessageWaitSeconds)
	if waitErr != nil {
		return nil, waitErr
	}
	return s.longPollReceive(ctx, queueName, sqsReceiveOptions{
		RequestStartMillis:    started,
		Max:                   max,
		VisibilityTimeout:     visibilityTimeout,
		WaitSeconds:           waitSeconds,
		MessageAttributeNames: in.MessageAttributeNames,
	})
}

// sqsReceiveOptions bundles the per-request settings that ride down
// the receive call chain. Threading individual params through
// longPollReceive → scanAndDeliverOnce → rotateMessagesForDelivery →
// tryDeliverCandidate → commitReceiveRotation gets unwieldy fast,
// especially as new optional fields like MessageAttributeNames land.
type sqsReceiveOptions struct {
	RequestStartMillis    int64
	Max                   int
	VisibilityTimeout     int64
	WaitSeconds           int64
	MessageAttributeNames []string
}

// resolveReceiveWaitSeconds picks the effective long-poll duration: the
// per-request WaitTimeSeconds if provided, else the queue default. AWS
// permits 0..20 and rejects anything outside with
// InvalidParameterValue; silently clamping a bad client value would
// mask bugs and change behavior (negative becomes immediate polling,
// oversized becomes long polls). The queue default is trusted — it was
// validated at SetQueueAttributes time.
func resolveReceiveWaitSeconds(requested *int64, queueDefault int64) (int64, error) {
	if requested == nil {
		return queueDefault, nil
	}
	v := *requested
	if v < 0 || v > sqsMaxReceiveMessageWaitSeconds {
		return 0, newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue, "WaitTimeSeconds must be between 0 and 20")
	}
	return v, nil
}

// longPollReceive performs one scan+rotate attempt; if it returned 0
// messages and the caller asked to wait, it polls the visibility index
// on a fixed interval until a message arrives, WaitTimeSeconds elapses,
// or the request context is canceled. Milestone 1 uses polling rather
// than the commit-stream notifier described in §7.3 of the design; the
// poll interval is short enough (200 ms) to mask the difference for
// typical client-side WaitTimeSeconds values.
//
// Scan errors are propagated to the caller so a backend / routing
// failure surfaces as an actionable 5xx instead of a silent empty 200
// that would stall consumers. Each pass re-resolves queue metadata so
// a DeleteQueue / PurgeQueue that commits during a long wait is
// observed on the very next scan — otherwise we'd keep scanning
// orphan keys under the old generation.
func (s *SQSServer) longPollReceive(ctx context.Context, queueName string, opts sqsReceiveOptions) ([]*sqsReceivedMessage, error) {
	delivered, err := s.scanAndDeliverOnce(ctx, queueName, opts)
	if err != nil {
		return nil, err
	}
	if len(delivered) > 0 || opts.WaitSeconds <= 0 {
		return delivered, nil
	}
	deadline := time.Now().Add(time.Duration(opts.WaitSeconds) * time.Second)
	ticker := time.NewTicker(sqsLongPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return delivered, nil
		case <-ticker.C:
		}
		if time.Now().After(deadline) {
			return delivered, nil
		}
		delivered, err = s.scanAndDeliverOnce(ctx, queueName, opts)
		if err != nil {
			return nil, err
		}
		if len(delivered) > 0 {
			return delivered, nil
		}
	}
}

// scanAndDeliverOnce is the scan+rotate pass the long-poll loop
// re-runs. Each pass takes its own snapshot so the OCC StartTS tracks
// the most recent visible_at for the candidates it picked, AND each
// pass re-reads queue metadata so a concurrent DeleteQueue /
// PurgeQueue that bumps the generation is observed immediately. If
// the queue has been deleted the method returns QueueDoesNotExist;
// scan errors and other non-retryable failures propagate.
//
// Scan and rotation are interleaved: a single scan page can be
// consumed entirely by FIFO group-lock skips or DLQ redrive, leaving
// the receive caller below opts.Max with deliverable messages still
// further along in the visibility index. Looping until either
// opts.Max is reached, the index is drained, or the wall-clock budget
// elapses prevents false-empty returns under poison-message backlogs
// or hot-FIFO-group fan-in.
func (s *SQSServer) scanAndDeliverOnce(ctx context.Context, queueName string, opts sqsReceiveOptions) ([]*sqsReceivedMessage, error) {
	readRequest := s.newReadRequest(ctx)
	defer readRequest.Close()
	ctx = readRequest.Context()

	readTimestamp, err := s.beginTxnReadTimestamp(ctx, "sqs receive message: begin read timestamp")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	ctx = readTimestamp.WithDispatchVoucher(ctx)
	readTS := readTimestamp.Timestamp()
	meta, exists, err := s.loadQueueMetaAt(ctx, queueName, readTS)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !exists {
		return nil, newSQSAPIError(http.StatusBadRequest, sqsErrQueueDoesNotExist, "queue does not exist")
	}
	pageSize := opts.Max * sqsReceiveScanOverfetchFactor
	if pageSize > sqsVisScanPageLimit {
		pageSize = sqsVisScanPageLimit
	}
	deadline := time.Now().Add(sqsVisScanWallClockBudget)
	delivered := make([]*sqsReceivedMessage, 0, opts.Max)
	// Per-partition fanout. effectivePartitionCount returns 1 on
	// legacy / non-partitioned queues (and on perQueue throughput
	// mode, where every group hashes to partition 0 — see
	// effectivePartitionCount doc), so this loop is byte-identical
	// to the pre-fanout path on those queues. Partitions are
	// scanned sequentially so the wall-clock + opts.Max budgets are
	// shared across the whole receive call instead of being
	// multiplied by N.
	//
	// Rotate the starting partition with a per-queue counter so a
	// sustained backlog on a single partition cannot permanently
	// starve the others: a fixed start at 0 lets opts.Max fill from
	// partition 0 on every call, so messages in higher-index
	// partitions are never observed while the head queue stays hot.
	// FIFO ordering is unaffected because a MessageGroupId hashes to
	// exactly one partition (partitionFor is deterministic), so
	// cross-partition iteration order does not reorder messages
	// within any group.
	partitions := effectivePartitionCount(meta)
	startOffset := s.nextReceiveFanoutStart(queueName, partitions)
	for i := uint32(0); i < partitions; i++ {
		if len(delivered) >= opts.Max {
			break
		}
		if time.Now().After(deadline) {
			return delivered, nil
		}
		partition := (startOffset + i) % partitions
		batch := opts
		batch.Max -= len(delivered)
		fresh, err := s.scanAndDeliverPartition(ctx, queueName, meta, partition, readTS, deadline, pageSize, batch)
		if err != nil {
			return delivered, err
		}
		delivered = append(delivered, fresh...)
	}
	return delivered, nil
}

// nextReceiveFanoutStart returns the starting partition index for a
// partitioned ReceiveMessage call. The counter is keyed by queueName
// so each queue's rotation depends only on its own receive cadence
// — a server-wide counter (round 3) aliases when other queues
// interleave with strides that share a factor with PartitionCount
// (Codex P1 round 4).
//
// PartitionCount is power-of-two (validator), so mask-AND is modulo;
// consecutive receives on the same queue walk every partition in
// strict round-robin. Returns 0 on legacy / non-partitioned queues
// (partitions <= 1) without touching the map so unconfigured queues
// pay no per-call allocation.
func (s *SQSServer) nextReceiveFanoutStart(queueName string, partitions uint32) uint32 {
	if partitions <= 1 {
		return 0
	}
	v, ok := s.receiveFanoutCounters.Load(queueName)
	if !ok {
		v, _ = s.receiveFanoutCounters.LoadOrStore(queueName, &atomic.Uint32{})
	}
	counter, _ := v.(*atomic.Uint32)
	return counter.Add(1) & (partitions - 1)
}

// dropReceiveFanoutCounter removes any per-queue fanout-rotation
// counter for queueName. Mirrors throttle.invalidateQueueBuckets: called
// from the same DeleteQueue and genuine-CreateQueue paths so the
// sync.Map does not retain a counter for every queue name the
// process has ever served. Without this, repeated create/delete of
// unique queue names (multi-tenant or high-churn workloads) leaks
// one entry per name for the lifetime of the process. No-op when
// the queue never produced a partitioned receive (entry absent).
func (s *SQSServer) dropReceiveFanoutCounter(queueName string) {
	s.receiveFanoutCounters.Delete(queueName)
}

// scanAndDeliverPartition pages the visibility index for one
// partition under the shared wall-clock + per-call max budget. On
// legacy / non-partitioned queues the caller invokes this exactly
// once with partition=0 and the bounds come from
// sqsMsgVisScanBoundsDispatch's legacy branch — byte-identical to
// the pre-fanout scanAndDeliverOnce body.
func (s *SQSServer) scanAndDeliverPartition(ctx context.Context, queueName string, meta *sqsQueueMeta, partition uint32, readTS uint64, deadline time.Time, pageSize int, opts sqsReceiveOptions) ([]*sqsReceivedMessage, error) {
	if err := checkFifoDelayReady(meta); err != nil {
		return nil, err
	}
	now := time.Now().UnixMilli()
	start, end := sqsMsgVisScanBoundsDispatch(meta, queueName, partition, meta.Generation, now)
	delivered := make([]*sqsReceivedMessage, 0, opts.Max)
	var fifoState sqsFifoReceiveState
	for len(delivered) < opts.Max {
		if time.Now().After(deadline) {
			return delivered, nil
		}
		page, next, done, scanErr := s.scanOneVisibleMessagePage(ctx, start, end, pageSize, readTS, partition)
		if scanErr != nil {
			return nil, scanErr
		}
		if len(page) == 0 {
			return delivered, nil
		}
		batch := opts
		batch.Max -= len(delivered)
		fresh, err := s.rotateMessagesForDelivery(ctx, queueName, meta, page, readTS, batch, &fifoState)
		if err != nil {
			return delivered, err
		}
		delivered = append(delivered, fresh...)
		if done {
			return delivered, nil
		}
		start = next
	}
	return delivered, nil
}

// resolveReceiveMaxMessages validates MaxNumberOfMessages against the
// AWS-documented range [1, 10]. An omitted value defaults to 1.
// Anything explicitly outside the range is an InvalidParameterValue
// — silently clamping would let a caller bug (e.g. passing 0 or a
// negative value) change to active polling behavior without surfacing
// the error, matching the same policy we apply to WaitTimeSeconds.
func resolveReceiveMaxMessages(requested *int) (int, error) {
	if requested == nil {
		return sqsReceiveDefaultMaxMessages, nil
	}
	v := *requested
	if v < 1 || v > sqsReceiveHardMaxMessages {
		return 0, newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue, "MaxNumberOfMessages must be between 1 and 10")
	}
	return v, nil
}

// scanVisibleMessageCandidates returns vis-index entries with
// visible_at <= now, up to limit. Each entry carries the key (needed
// for the delete-old-vis step), the message_id pointed at by its
// value, and the partition the vis-index entry was found under (so
// downstream rotate / delete / expire helpers can look up data /
// byage / group-lock keys in the same partition the message was
// originally stored under). On legacy queues partition is always 0.
type sqsMsgCandidate struct {
	visKey    []byte
	messageID string
	partition uint32
	groupID   uint64
}

type sqsGroupScanner interface {
	store.MVCCStore
	ScanGroupAt(ctx context.Context, groupID uint64, start []byte, end []byte, limit int, ts uint64) ([]*store.KVPair, error)
}

type sqsGroupGetter interface {
	store.MVCCStore
	GetGroupAt(ctx context.Context, groupID uint64, key []byte, ts uint64) ([]byte, error)
}

// sqsVisScanWallClockBudget caps how long the scan + deliver loop may
// spend paging the visibility index. The receive path filters
// candidates after each scan page (FIFO group lock, retention expiry,
// DLQ redrive); without a wall-clock cap a queue with thousands of
// group-locked or poisoned messages ahead of one deliverable could
// pin the leader for many milliseconds.
const sqsVisScanWallClockBudget = 100 * time.Millisecond

// scanOneVisibleMessagePage reads a single page of the visibility
// index starting at `start`, returning the parsed candidates plus the
// cursor for the next page. `done=true` means the scan range is
// drained and the caller should stop paging. `partition` is stamped
// onto every candidate so downstream rotate / delete / expire
// helpers route to the same partition the vis-index entry was found
// under (legacy queues always pass 0).
func (s *SQSServer) scanOneVisibleMessagePage(ctx context.Context, start, end []byte, pageSize int, readTS uint64, partition uint32) ([]sqsMsgCandidate, []byte, bool, error) {
	kvs, groupID, err := s.scanVisibleIndexAt(ctx, start, end, pageSize, readTS)
	if err != nil {
		return nil, start, true, errors.WithStack(err)
	}
	if len(kvs) == 0 {
		return nil, start, true, nil
	}
	out := make([]sqsMsgCandidate, 0, len(kvs))
	for _, kvp := range kvs {
		out = append(out, sqsMsgCandidate{visKey: bytes.Clone(kvp.Key), messageID: string(kvp.Value), partition: partition, groupID: groupID})
	}
	if len(kvs) < pageSize {
		return out, start, true, nil
	}
	next := nextScanCursorAfter(kvs[len(kvs)-1].Key)
	if end != nil && bytes.Compare(next, end) >= 0 {
		return out, next, true, nil
	}
	return out, next, false, nil
}

func (s *SQSServer) scanVisibleIndexAt(ctx context.Context, start, end []byte, pageSize int, readTS uint64) ([]*store.KVPair, uint64, error) {
	if s.partitionResolver == nil || !s.partitionResolver.RecognisesPartitionedKey(start) {
		kvs, err := requestScanAt(ctx, s.store, start, end, pageSize, readTS)
		return kvs, 0, errors.WithStack(err)
	}
	groupID, ok := s.partitionResolver.ResolveGroup(start)
	if !ok {
		return nil, 0, errors.Errorf("sqs receive partition scan: no route for partitioned visibility key %q", start)
	}
	groupScanner, ok := s.store.(sqsGroupScanner)
	if !ok {
		return nil, 0, errors.New("sqs receive partition scan requires a group-aware shard store")
	}
	kvs, err := requestScanGroupAt(ctx, groupScanner, groupID, start, end, pageSize, readTS)
	return kvs, groupID, errors.WithStack(err)
}

// rotateMessagesForDelivery runs an OCC transaction per candidate to
// rotate its visibility entry + receipt token. Expected race
// conditions (the message was deleted between scan and load, or
// another worker already rotated the same candidate — ErrWriteConflict)
// skip the candidate rather than aborting the whole batch; AWS lets
// ReceiveMessage return fewer messages than requested. But any
// non-retryable dispatch error (coordinator outage, shard routing
// failure, storage failure) propagates, because silently returning
// an empty 200 in those cases would stall consumers and hide the
// incident.
// loadCandidateRecord fetches and decodes the message record for a
// receive candidate. Returns (rec, dataKey, skip, err):
//   - skip=true, err=nil : ErrKeyNotFound race; caller skips this one.
//   - skip=false, err!=nil : non-retryable; propagate.
//   - skip=false, err=nil : record loaded.
func (s *SQSServer) loadCandidateRecord(ctx context.Context, queueName string, meta *sqsQueueMeta, gen uint64, cand sqsMsgCandidate, readTS uint64) (*sqsMessageRecord, []byte, bool, error) {
	dataKey := sqsMsgDataKeyDispatch(meta, queueName, cand.partition, gen, cand.messageID)
	var raw []byte
	var err error
	if cand.groupID != 0 {
		groupGetter, ok := s.store.(sqsGroupGetter)
		if !ok {
			return nil, dataKey, false, errors.New("sqs receive candidate load requires a group-aware shard store")
		}
		raw, err = requestGetGroupAt(ctx, groupGetter, cand.groupID, dataKey, readTS)
	} else {
		raw, err = s.getSQSAt(ctx, dataKey, readTS)
	}
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return nil, dataKey, true, nil
		}
		return nil, dataKey, false, errors.WithStack(err)
	}
	rec, err := decodeSQSMessageRecord(raw)
	if err != nil {
		return nil, dataKey, false, err
	}
	return rec, dataKey, false, nil
}

// Unknown outcomes and route fences take precedence over any nested expected
// race: an empty receive must not stand in for a lost decision or a moved route.
func isIgnorableSQSReceiveRace(err error) bool {
	if errors.Is(err, kv.ErrTransactionOutcomeUnknown) || isRouteWriteFencedError(err) {
		return false
	}
	// A status joined with a local conflict does not prove the remote outcome.
	type grpcStatusCarrier interface{ GRPCStatus() *status.Status }
	var carrier grpcStatusCarrier
	return !errors.As(err, &carrier) && isIgnorableTransactRaceError(err)
}

// expireMessage removes a retention-expired record and both indexes atomically.
// An expected OCC race permits skipping it, but does not prove another worker
// deleted it. Operational failures and unknown decisions remain errors.
func (s *SQSServer) expireMessage(ctx context.Context, queueName string, meta *sqsQueueMeta, partition uint32, gen uint64, visKey, dataKey []byte, rec *sqsMessageRecord, readTS uint64) error {
	byAgeKey := sqsMsgByAgeKeyDispatch(meta, queueName, partition, gen, rec.SendTimestampMillis, rec.MessageID)
	readKeys := [][]byte{visKey, dataKey, sqsQueueMetaKey(queueName), sqsQueueGenKey(queueName)}
	elems := []*kv.Elem[kv.OP]{
		{Op: kv.Del, Key: visKey},
		{Op: kv.Del, Key: dataKey},
		{Op: kv.Del, Key: byAgeKey},
	}
	elems = appendFifoOrderDelete(elems, meta, queueName, partition, gen, rec)
	// FIFO retention expiry must release the group lock so a successor
	// in the same group can become deliverable. This mirrors the delete
	// and redrive paths.
	if rec.MessageGroupId != "" {
		lockKey := sqsMsgGroupKeyDispatch(meta, queueName, partition, gen, rec.MessageGroupId)
		lock, err := s.loadFifoGroupLock(ctx, queueName, meta, partition, gen, rec.MessageGroupId, readTS)
		if err != nil {
			return err
		}
		if lock != nil && lock.MessageID == rec.MessageID {
			readKeys = append(readKeys, lockKey)
			elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: lockKey})
		}
	}
	req := &kv.OperationGroup[kv.OP]{
		IsTxn:    true,
		StartTS:  readTS,
		ReadKeys: readKeys,
		Elems:    elems,
	}
	if err := s.dispatchSQSMutation(ctx, req); err != nil {
		if isIgnorableSQSReceiveRace(err) {
			return nil
		}
		return errors.WithStack(err)
	}
	return nil
}

func (s *SQSServer) rotateMessagesForDelivery(
	ctx context.Context,
	queueName string,
	meta *sqsQueueMeta,
	candidates []sqsMsgCandidate,
	readTS uint64,
	opts sqsReceiveOptions,
	fifoState *sqsFifoReceiveState,
) ([]*sqsReceivedMessage, error) {
	// Parse RedrivePolicy once per receive call rather than per
	// candidate. The struct only changes via SetQueueAttributes /
	// CreateQueue, so cross-candidate caching is safe.
	var redrive *parsedRedrivePolicy
	if meta.RedrivePolicy != "" {
		if p, err := parseRedrivePolicy(meta.RedrivePolicy); err == nil {
			redrive = p
		}
	}
	delivered := make([]*sqsReceivedMessage, 0, opts.Max)
	for _, cand := range candidates {
		if len(delivered) >= opts.Max {
			break
		}
		msg, skip, err := s.tryDeliverCandidate(ctx, queueName, meta, cand, readTS, opts, redrive, fifoState)
		if err != nil {
			return delivered, err
		}
		if skip {
			continue
		}
		delivered = append(delivered, msg)
	}
	return delivered, nil
}

// tryDeliverCandidate attempts one scan→load→rotate for a single
// candidate. The return triple is:
//
//   - (msg, false, nil)  → delivered, caller appends.
//   - (nil, true,  nil)  → expected race; skip this candidate only.
//     Covers ErrKeyNotFound (someone deleted the record between the
//     vis-index scan and our GetAt), plus non-fence dispatch races
//     like ErrWriteConflict / ErrTxnLocked (another receive rotated
//     the same record).
//   - (nil, false, err)  → non-retryable failure; propagate up the
//     stack so ReceiveMessage returns an actionable 5xx instead of
//     a false-empty 200.
func (s *SQSServer) tryDeliverCandidate(
	ctx context.Context,
	queueName string,
	meta *sqsQueueMeta,
	cand sqsMsgCandidate,
	readTS uint64,
	opts sqsReceiveOptions,
	redrive *parsedRedrivePolicy,
	fifoState *sqsFifoReceiveState,
) (*sqsReceivedMessage, bool, error) {
	gen := meta.Generation
	rec, dataKey, skip, err := s.loadCandidateRecord(ctx, queueName, meta, gen, cand, readTS)
	if skip || err != nil {
		return nil, skip, err
	}
	if handled, skip, err := s.discardBeforeReceive(ctx, queueName, meta, cand, dataKey, rec, readTS, redrive); handled {
		return nil, skip, err
	}
	// FIFO group lock filter: skip candidates whose group is held by
	// another in-flight message. Standard queues short-circuit because
	// MessageGroupId is empty.
	if rec.MessageGroupId != "" {
		return s.tryDeliverFifoCandidate(ctx, queueName, meta, cand, dataKey, rec, readTS, opts, redrive, fifoState)
	}
	return s.commitReceiveRotation(ctx, queueName, meta, cand, dataKey, rec, readTS, opts, nil, fifoLockAcquire)
}

func (s *SQSServer) discardBeforeReceive(ctx context.Context, queueName string, meta *sqsQueueMeta, cand sqsMsgCandidate, dataKey []byte, rec *sqsMessageRecord, readTS uint64, redrive *parsedRedrivePolicy) (handled bool, skip bool, err error) {
	if expired, expiryErr := s.handleRetentionExpiry(ctx, queueName, meta, cand, dataKey, rec, meta.MessageRetentionSeconds, readTS); expired || expiryErr != nil {
		return true, expired, expiryErr
	}
	if !shouldRedrive(rec, redrive) {
		return false, false, nil
	}
	moved, err := s.redriveCandidateToDLQ(ctx, queueName, meta, cand, dataKey, rec, redrive, s.queueArn(queueName), readTS)
	if err != nil {
		return true, false, err
	}
	return true, moved, nil
}

func (s *SQSServer) tryDeliverFifoCandidate(ctx context.Context, queueName string, meta *sqsQueueMeta, cand sqsMsgCandidate, dataKey []byte, rec *sqsMessageRecord, readTS uint64, opts sqsReceiveOptions, redrive *parsedRedrivePolicy, fifoState *sqsFifoReceiveState) (*sqsReceivedMessage, bool, error) {
	if _, attempted := fifoState.attempted[rec.MessageGroupId]; attempted {
		return nil, true, nil
	}
	head, state, lockKey, err := s.resolveFifoCandidate(ctx, queueName, meta, cand, rec, readTS)
	if err != nil {
		return nil, false, err
	}
	if state == fifoLockSkip {
		return nil, true, nil
	}
	fifoState.markAttempted(rec.MessageGroupId)
	if head != nil {
		cand, rec, dataKey = head.candidate, head.record, head.dataKey
		if handled, skip, err := s.discardBeforeReceive(ctx, queueName, meta, cand, dataKey, rec, readTS, redrive); handled {
			return nil, skip, err
		}
	}
	return s.commitReceiveRotation(ctx, queueName, meta, cand, dataKey, rec, readTS, opts, lockKey, state)
}

// handleRetentionExpiry deletes the candidate inline when its
// send age exceeds MessageRetentionPeriod, so the vis-index scan
// does not keep re-finding it. Returns (expired, err): expired=true
// means the candidate has been (or is being) reaped and the caller
// must skip.
func (s *SQSServer) handleRetentionExpiry(ctx context.Context, queueName string, meta *sqsQueueMeta, cand sqsMsgCandidate, dataKey []byte, rec *sqsMessageRecord, retentionSeconds int64, readTS uint64) (bool, error) {
	if retentionSeconds <= 0 {
		return false, nil
	}
	now := time.Now().UnixMilli()
	if now-rec.SendTimestampMillis <= retentionSeconds*sqsMillisPerSecond {
		return false, nil
	}
	if err := s.expireMessage(ctx, queueName, meta, cand.partition, meta.Generation, cand.visKey, dataKey, rec, readTS); err != nil {
		return false, err
	}
	return true, nil
}

// commitReceiveRotation runs the final OCC dispatch that rotates
// receipt token + visibility index for a non-expired candidate. When
// the candidate carries a MessageGroupId the transaction also
// installs (or refreshes) the per-group lock so a later message in
// the same group cannot overtake it on the next receive.
func (s *SQSServer) commitReceiveRotation(ctx context.Context, queueName string, meta *sqsQueueMeta, cand sqsMsgCandidate, dataKey []byte, rec *sqsMessageRecord, readTS uint64, opts sqsReceiveOptions, lockKey []byte, lockState fifoCandidateLockState) (*sqsReceivedMessage, bool, error) {
	gen := meta.Generation
	newToken, err := newReceiptToken()
	if err != nil {
		return nil, false, err
	}
	now := time.Now().UnixMilli()
	newVisibleAt := rec.rotateReceipt(opts, newToken, now)
	recordBytes, err := encodeSQSMessageRecord(rec)
	if err != nil {
		return nil, false, err
	}
	newVisKey := sqsMsgVisKeyDispatch(meta, queueName, cand.partition, gen, newVisibleAt, cand.messageID)
	req, err := buildReceiveRotationOps(queueName, cand, dataKey, recordBytes, newVisKey, lockKey, lockState, newVisibleAt, readTS)
	if err != nil {
		return nil, false, err
	}
	if err := s.dispatchSQSMutation(ctx, req); err != nil {
		if isIgnorableSQSReceiveRace(err) {
			return nil, true, nil
		}
		return nil, false, errors.WithStack(err)
	}
	// Hot-partition observability (§11 PR 7): record the per-
	// (queue, partition) receive-rotation. Same gating rule as
	// the send path — only partitioned queues emit (the metric
	// would be uninformative for legacy queues that always sit
	// on partition 0). meta is dereferenced above, so we don't
	// re-check for nil here.
	if meta.PartitionCount > 1 {
		s.observePartitionMessage(queueName, cand.partition, SQSPartitionActionReceive)
	}

	handle, err := encodeReceiptHandleDispatch(meta, cand.partition, gen, cand.messageID, newToken)
	if err != nil {
		return nil, false, err
	}
	sysAttrs := buildReceiveSysAttributes(rec)
	resp := &sqsReceivedMessage{
		MessageID: cand.messageID, ReceiptHandle: handle, Body: string(rec.Body), MD5OfBody: rec.MD5OfBody, Attributes: sysAttrs,
	}
	if filtered := selectMessageAttributes(rec.MessageAttributes, opts.MessageAttributeNames); len(filtered) > 0 {
		resp.MessageAttributes = filtered
		resp.MD5OfMessageAttributes = md5OfAttributesHex(filtered)
	}
	return resp, false, nil
}

func (rec *sqsMessageRecord) rotateReceipt(opts sqsReceiveOptions, newToken []byte, now int64) int64 {
	start := opts.RequestStartMillis
	if start == 0 {
		start = now
	}
	newVisibleAt := min(now+opts.VisibilityTimeout*sqsMillisPerSecond, start+sqsChangeVisibilityMaxSeconds*sqsMillisPerSecond)
	rec.VisibleAtMillis = newVisibleAt
	rec.ReceiptStartMillis = start
	rec.CurrentReceiptToken = newToken
	rec.ReceiveCount++
	if rec.FirstReceiveMillis == 0 {
		rec.FirstReceiveMillis = now
	}
	return newVisibleAt
}

// buildReceiveRotationOps assembles the OCC OperationGroup for a
// successful receive rotation. The FIFO group lock branch is split out
// here so commitReceiveRotation stays under the cyclomatic budget.
func buildReceiveRotationOps(
	queueName string,
	cand sqsMsgCandidate,
	dataKey []byte,
	recordBytes []byte,
	newVisKey []byte,
	lockKey []byte,
	lockState fifoCandidateLockState,
	newVisibleAt int64,
	readTS uint64,
) (*kv.OperationGroup[kv.OP], error) {
	readKeys := [][]byte{cand.visKey, dataKey, sqsQueueMetaKey(queueName), sqsQueueGenKey(queueName)}
	elems := []*kv.Elem[kv.OP]{
		{Op: kv.Del, Key: cand.visKey},
		{Op: kv.Put, Key: newVisKey, Value: []byte(cand.messageID)},
		{Op: kv.Put, Key: dataKey, Value: recordBytes},
	}
	if lockKey != nil {
		_ = lockState // both fifoLockOwn and fifoLockAcquire write the same shape; documented for clarity
		readKeys = append(readKeys, lockKey)
		mut, err := fifoLockMutationsForReceive(lockKey, cand.messageID, newVisibleAt)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		elems = append(elems, mut...)
	}
	return &kv.OperationGroup[kv.OP]{
		IsTxn:    true,
		StartTS:  readTS,
		ReadKeys: readKeys,
		Elems:    elems,
	}, nil
}

// buildReceiveSysAttributes flattens the message record's system
// attributes into the AWS-shaped string map. Splitting it out keeps
// commitReceiveRotation under the cyclomatic budget.
func buildReceiveSysAttributes(rec *sqsMessageRecord) map[string]string {
	sysAttrs := map[string]string{
		"ApproximateReceiveCount":          strconv.FormatInt(rec.ReceiveCount, 10),
		"SentTimestamp":                    strconv.FormatInt(rec.SendTimestampMillis, 10),
		"ApproximateFirstReceiveTimestamp": strconv.FormatInt(rec.FirstReceiveMillis, 10),
	}
	if rec.MessageGroupId != "" {
		sysAttrs["MessageGroupId"] = rec.MessageGroupId
	}
	if rec.MessageDeduplicationId != "" {
		sysAttrs["MessageDeduplicationId"] = rec.MessageDeduplicationId
	}
	if rec.SequenceNumber > 0 {
		sysAttrs["SequenceNumber"] = strconv.FormatUint(rec.SequenceNumber, 10)
	}
	if rec.DeadLetterSourceArn != "" {
		sysAttrs["DeadLetterQueueSourceArn"] = rec.DeadLetterSourceArn
	}
	return sysAttrs
}

// selectMessageAttributes filters the stored MessageAttributes by the
// names the caller asked for. AWS supports:
//
//   - omission / empty list  → return no attributes.
//   - "All" or ".*"          → return everything.
//   - explicit list          → return only those exact names.
//
// Returning a non-empty filter means the response also carries an
// MD5OfMessageAttributes computed over the *filtered* set so SDKs that
// re-verify the digest do not see a hash over attributes they did not
// receive.
func selectMessageAttributes(attrs map[string]sqsMessageAttributeValue, names []string) map[string]sqsMessageAttributeValue {
	if len(attrs) == 0 || len(names) == 0 {
		return nil
	}
	all := false
	want := make(map[string]bool, len(names))
	for _, n := range names {
		if n == "All" || n == ".*" {
			all = true
			break
		}
		want[n] = true
	}
	if all {
		return attrs
	}
	out := make(map[string]sqsMessageAttributeValue, len(want))
	for name, v := range attrs {
		if want[name] {
			out[name] = v
		}
	}
	return out
}

func (s *SQSServer) deleteMessage(w http.ResponseWriter, r *http.Request) {
	var in sqsDeleteMessageInput
	if err := decodeSQSJSONInput(r, &in); err != nil {
		writeSQSErrorFromErr(w, err)
		return
	}
	queueName, handle, err := s.parseQueueAndReceipt(in.QueueUrl, in.ReceiptHandle)
	if err != nil {
		writeSQSErrorFromErr(w, err)
		return
	}
	if !s.chargeQueue(w, r, queueName, bucketActionReceive, 1) {
		return
	}
	if err := s.deleteMessageWithRetry(r.Context(), queueName, handle); err != nil {
		writeSQSErrorFromErr(w, err)
		return
	}
	writeSQSJSON(w, map[string]any{})
}

func (s *SQSServer) deleteMessageCore(ctx context.Context, queueName string, handle *decodedReceiptHandle) error {
	if err := s.chargeQueueErr(ctx, queueName, bucketActionReceive, 1); err != nil {
		return err
	}
	return s.deleteMessageWithRetry(ctx, queueName, handle)
}

// deleteMessageWithRetry runs the load-check-commit flow under one OCC
// budget. AWS SQS semantics: a stale receipt handle (message already
// gone, or token rotated by another consumer) is a 200 no-op, NOT an
// error. The only error cases are structural (malformed handle, caught
// before this function) and infrastructure (retry budget exhausted).
// ErrWriteConflict on the delete Dispatch means a concurrent rotation
// / delete landed between our read and our commit; we retry so the
// next pass either sees the rotated token (no-op success) or the
// missing record (no-op success).
func (s *SQSServer) deleteMessageWithRetry(ctx context.Context, queueName string, handle *decodedReceiptHandle) error {
	backoff := transactRetryInitialBackoff
	deadline := time.Now().Add(transactRetryMaxDuration)
	for range transactRetryMaxAttempts {
		meta, rec, dataKey, readTimestamp, outcome, err := s.loadMessageForDelete(ctx, queueName, handle)
		if err != nil {
			return err
		}
		if outcome == sqsDeleteNoOp {
			return nil
		}
		readTS := readTimestamp.Timestamp()
		req, err := s.buildDeleteOps(ctx, queueName, meta, handle, rec, dataKey, readTS)
		if err != nil {
			return err
		}
		dispatchCtx := readTimestamp.WithDispatchVoucher(ctx)
		if err := s.dispatchSQSMutation(dispatchCtx, req); err == nil {
			// Hot-partition observability (§11 PR 7): record the
			// successful delete on the partitioned commit branch
			// only. Legacy queues stay off the metric.
			if meta != nil && meta.PartitionCount > 1 {
				s.observePartitionMessage(queueName, handle.Partition, SQSPartitionActionDelete)
			}
			return nil
		} else if !isRetryableTransactWriteError(err) {
			return errors.WithStack(err)
		}
		if err := waitRetryWithDeadline(ctx, deadline, backoff); err != nil {
			return errors.WithStack(err)
		}
		backoff = nextTransactRetryBackoff(backoff)
	}
	return newSQSAPIError(http.StatusInternalServerError, sqsErrInternalFailure, "delete message retry attempts exhausted")
}

// buildDeleteOps assembles the OCC OperationGroup for a DeleteMessage
// commit. The FIFO group-lock release branch lives here so the
// retry-loop wrapper stays readable and within the cyclomatic budget.
func (s *SQSServer) buildDeleteOps(ctx context.Context, queueName string, meta *sqsQueueMeta, handle *decodedReceiptHandle, rec *sqsMessageRecord, dataKey []byte, readTS uint64) (*kv.OperationGroup[kv.OP], error) {
	visKey := sqsMsgVisKeyDispatch(meta, queueName, handle.Partition, handle.QueueGeneration, rec.VisibleAtMillis, rec.MessageID)
	byAgeKey := sqsMsgByAgeKeyDispatch(meta, queueName, handle.Partition, handle.QueueGeneration, rec.SendTimestampMillis, rec.MessageID)
	readKeys := [][]byte{dataKey, visKey, sqsQueueMetaKey(queueName), sqsQueueGenKey(queueName)}
	elems := []*kv.Elem[kv.OP]{
		{Op: kv.Del, Key: dataKey},
		{Op: kv.Del, Key: visKey},
		{Op: kv.Del, Key: byAgeKey},
	}
	elems = appendFifoOrderDelete(elems, meta, queueName, handle.Partition, handle.QueueGeneration, rec)
	if rec.MessageGroupId != "" {
		lockKey := sqsMsgGroupKeyDispatch(meta, queueName, handle.Partition, handle.QueueGeneration, rec.MessageGroupId)
		lock, err := s.loadFifoGroupLock(ctx, queueName, meta, handle.Partition, handle.QueueGeneration, rec.MessageGroupId, readTS)
		if err != nil {
			return nil, err
		}
		if lock != nil && lock.MessageID == rec.MessageID {
			readKeys = append(readKeys, lockKey)
			elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: lockKey})
		}
	}
	return &kv.OperationGroup[kv.OP]{
		IsTxn:    true,
		StartTS:  readTS,
		ReadKeys: readKeys,
		Elems:    elems,
	}, nil
}

// sqsDeleteOutcome is a ternary tag returned by loadMessageForDelete so
// the caller can cleanly distinguish the AWS-idempotent no-op case from
// the proceed-to-commit case without conflating them with errors.
type sqsDeleteOutcome int

const (
	sqsDeleteProceed sqsDeleteOutcome = iota
	sqsDeleteNoOp
)

// loadMessageForDelete reads the message record and classifies the
// outcome for AWS-compatible DeleteMessage semantics: structural errors
// propagate; missing records and token mismatches on an otherwise-valid
// queue return sqsDeleteNoOp; matching tokens return sqsDeleteProceed
// with the loaded record. The ReadTimestamp it took the snapshot at is
// returned so the caller can pass it as StartTS on the OCC dispatch and
// bind any Phase-D applied-read voucher to that dispatch,
// pinning the read-write conflict detection window.
//
// The caller-supplied QueueUrl is cross-checked against the handle's
// embedded queue_generation: if the queue does not exist or its current
// generation does not match the handle's generation, the handle refers
// to a different (or recreated) queue and we reject it as a structural
// error — silently succeeding would let misrouted deletes ack messages
// that cannot possibly be deleted on this queue.
func (s *SQSServer) loadMessageForDelete(ctx context.Context, queueName string, handle *decodedReceiptHandle) (*sqsQueueMeta, *sqsMessageRecord, []byte, kv.ReadTimestamp, sqsDeleteOutcome, error) {
	readTimestamp, err := s.beginTxnReadTimestamp(ctx, "sqs delete message: begin read timestamp")
	if err != nil {
		return nil, nil, nil, kv.ReadTimestamp{}, sqsDeleteProceed, errors.WithStack(err)
	}
	readTS := readTimestamp.Timestamp()
	meta, exists, err := s.loadQueueMetaAt(ctx, queueName, readTS)
	if err != nil {
		return nil, nil, nil, readTimestamp, sqsDeleteProceed, errors.WithStack(err)
	}
	if !exists {
		return nil, nil, nil, readTimestamp, sqsDeleteProceed, newSQSAPIError(http.StatusBadRequest, sqsErrQueueDoesNotExist, "queue does not exist")
	}
	if meta.Generation != handle.QueueGeneration {
		return nil, nil, nil, readTimestamp, sqsDeleteProceed, newSQSAPIError(http.StatusBadRequest, sqsErrReceiptHandleInvalid, "receipt handle does not belong to this queue")
	}
	if err := validateReceiptHandleVersion(meta, handle); err != nil {
		return nil, nil, nil, readTimestamp, sqsDeleteProceed, newSQSAPIError(http.StatusBadRequest, sqsErrReceiptHandleInvalid, "receipt handle is not valid for this queue")
	}
	dataKey := sqsMsgDataKeyDispatch(meta, queueName, handle.Partition, handle.QueueGeneration, handle.MessageIDHex)
	raw, err := s.getSQSAt(ctx, dataKey, readTS)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return meta, nil, nil, readTimestamp, sqsDeleteNoOp, nil
		}
		return nil, nil, nil, readTimestamp, sqsDeleteProceed, errors.WithStack(err)
	}
	rec, err := decodeSQSMessageRecord(raw)
	if err != nil {
		return nil, nil, nil, readTimestamp, sqsDeleteProceed, errors.WithStack(err)
	}
	if !bytes.Equal(rec.CurrentReceiptToken, handle.ReceiptToken) {
		return meta, nil, nil, readTimestamp, sqsDeleteNoOp, nil
	}
	return meta, rec, dataKey, readTimestamp, sqsDeleteProceed, nil
}

func (s *SQSServer) changeMessageVisibility(w http.ResponseWriter, r *http.Request) {
	var in sqsChangeVisibilityInput
	if err := decodeSQSJSONInput(r, &in); err != nil {
		writeSQSErrorFromErr(w, err)
		return
	}
	// AWS requires VisibilityTimeout on ChangeMessageVisibility —
	// omitting it returns MissingParameter, not an implicit 0 (which
	// would unconditionally make the message visible).
	if in.VisibilityTimeout == nil {
		writeSQSError(w, http.StatusBadRequest, sqsErrMissingParameter, "VisibilityTimeout is required")
		return
	}
	timeout := *in.VisibilityTimeout
	if timeout < 0 || timeout > sqsChangeVisibilityMaxSeconds {
		writeSQSError(w, http.StatusBadRequest, sqsErrInvalidAttributeValue, "VisibilityTimeout out of range")
		return
	}
	queueName, handle, err := s.parseQueueAndReceipt(in.QueueUrl, in.ReceiptHandle)
	if err != nil {
		writeSQSErrorFromErr(w, err)
		return
	}
	if !s.chargeQueue(w, r, queueName, bucketActionReceive, 1) {
		return
	}
	if err := s.changeVisibilityWithRetry(r.Context(), queueName, handle, timeout); err != nil {
		writeSQSErrorFromErr(w, err)
		return
	}
	writeSQSJSON(w, map[string]any{})
}

func (s *SQSServer) changeMessageVisibilityCore(ctx context.Context, queueName string, handle *decodedReceiptHandle, timeout int64) error {
	if timeout < 0 || timeout > sqsChangeVisibilityMaxSeconds {
		return newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue, "VisibilityTimeout out of range")
	}
	if err := s.chargeQueueErr(ctx, queueName, bucketActionReceive, 1); err != nil {
		return err
	}
	return s.changeVisibilityWithRetry(ctx, queueName, handle, timeout)
}

// visibilityExtensionFits measures twelve hours from the receive that issued
// this receipt. Releasing it immediately remains possible at any age.
func visibilityExtensionFits(start, now, seconds int64) bool {
	return seconds == 0 || (start > 0 && seconds > 0 && seconds <= sqsChangeVisibilityMaxSeconds &&
		now-start <= (sqsChangeVisibilityMaxSeconds-seconds)*sqsMillisPerSecond)
}

func (rec *sqsMessageRecord) changedVisibilityDeadline(now, seconds int64) (int64, error) {
	if rec.VisibleAtMillis <= now {
		return 0, newSQSAPIError(http.StatusBadRequest, sqsErrMessageNotInflight, "message is not currently in flight")
	}
	// An older row lacks the start of this receipt. Honor its existing
	// grant and allow shortening; redelivery supplies a fresh start.
	next := now + seconds*sqsMillisPerSecond
	legacyShorten := rec.ReceiptStartMillis == 0 && next <= rec.VisibleAtMillis
	if !legacyShorten && !visibilityExtensionFits(rec.ReceiptStartMillis, now, seconds) {
		return 0, newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue, "visibility timeout exceeds the remaining receipt lifetime")
	}
	return next, nil
}

// changeVisibilityWithRetry runs the validate-and-swap flow under an OCC
// retry budget. ReadKeys cover the data record and the current vis
// entry; a concurrent receive or delete will bump their commitTS past
// our startTS and we re-validate.
func (s *SQSServer) changeVisibilityWithRetry(ctx context.Context, queueName string, handle *decodedReceiptHandle, newTimeout int64) error {
	backoff := transactRetryInitialBackoff
	deadline := time.Now().Add(transactRetryMaxDuration)
	for range transactRetryMaxAttempts {
		meta, rec, dataKey, readTimestamp, apiErr := s.loadAndVerifyMessage(ctx, queueName, handle)
		if apiErr != nil {
			return apiErr
		}
		readTS := readTimestamp.Timestamp()
		now := time.Now().UnixMilli()
		next, err := rec.changedVisibilityDeadline(now, newTimeout)
		if err != nil {
			return err
		}
		oldVisKey := sqsMsgVisKeyDispatch(meta, queueName, handle.Partition, handle.QueueGeneration, rec.VisibleAtMillis, rec.MessageID)
		rec.VisibleAtMillis = next
		recordBytes, err := encodeSQSMessageRecord(rec)
		if err != nil {
			return errors.WithStack(err)
		}
		newVisKey := sqsMsgVisKeyDispatch(meta, queueName, handle.Partition, handle.QueueGeneration, rec.VisibleAtMillis, rec.MessageID)
		// StartTS pins OCC to the snapshot; without it the coordinator
		// would auto-assign a newer StartTS and a concurrent receive /
		// delete that commits between our load and dispatch could slip
		// past the ReadKeys validation. Meta + generation keys are
		// included so a DeleteQueue race (which only mutates those
		// two keys) also forces this visibility change to abort.
		req := &kv.OperationGroup[kv.OP]{
			IsTxn:    true,
			StartTS:  readTS,
			ReadKeys: [][]byte{dataKey, oldVisKey, sqsQueueMetaKey(queueName), sqsQueueGenKey(queueName)},
			Elems: []*kv.Elem[kv.OP]{
				{Op: kv.Del, Key: oldVisKey},
				{Op: kv.Put, Key: newVisKey, Value: []byte(rec.MessageID)},
				{Op: kv.Put, Key: dataKey, Value: recordBytes},
			},
		}
		dispatchCtx := readTimestamp.WithDispatchVoucher(ctx)
		if err := s.dispatchSQSMutation(dispatchCtx, req); err == nil {
			return nil
		} else if !isRetryableTransactWriteError(err) {
			return errors.WithStack(err)
		}
		if err := waitRetryWithDeadline(ctx, deadline, backoff); err != nil {
			return errors.WithStack(err)
		}
		backoff = nextTransactRetryBackoff(backoff)
	}
	return newSQSAPIError(http.StatusInternalServerError, sqsErrInternalFailure, "change visibility retry attempts exhausted")
}

// parseQueueAndReceipt extracts the queue name and decodes the receipt
// handle from a DeleteMessage / ChangeMessageVisibility input.
func (s *SQSServer) parseQueueAndReceipt(queueUrl, receiptHandle string) (string, *decodedReceiptHandle, error) {
	queueName, err := queueNameFromURL(queueUrl)
	if err != nil {
		return "", nil, err
	}
	handle, err := decodeClientReceiptHandle(receiptHandle)
	if err != nil {
		return "", nil, newSQSAPIError(http.StatusBadRequest, sqsErrReceiptHandleInvalid, sqsErrMsgReceiptHandleUnparseable)
	}
	return queueName, handle, nil
}

// loadAndVerifyMessage reads the data record for the given handle and
// verifies that the receipt token matches the current one on record.
// Returns the record, its key, the ReadTimestamp the read ran at, or a
// typed SQS error. Callers use the snapshot as StartTS on the OCC
// dispatch and bind its Phase-D applied-read voucher so concurrent commits
// cannot slip past ReadKeys.
//
// The caller-supplied QueueUrl is cross-checked against the handle's
// embedded queue_generation, mirroring loadMessageForDelete: an
// existing DeleteQueue leaves orphan message keys until retention
// cleans them up, so a handle from a deleted / recreated queue must
// be rejected with ReceiptHandleIsInvalid instead of silently
// mutating the orphan record.
func (s *SQSServer) loadAndVerifyMessage(ctx context.Context, queueName string, handle *decodedReceiptHandle) (*sqsQueueMeta, *sqsMessageRecord, []byte, kv.ReadTimestamp, error) {
	readTimestamp, err := s.beginTxnReadTimestamp(ctx, "sqs change message visibility: begin read timestamp")
	if err != nil {
		return nil, nil, nil, kv.ReadTimestamp{}, errors.WithStack(err)
	}
	readTS := readTimestamp.Timestamp()
	meta, exists, err := s.loadQueueMetaAt(ctx, queueName, readTS)
	if err != nil {
		return nil, nil, nil, readTimestamp, errors.WithStack(err)
	}
	if !exists {
		return nil, nil, nil, readTimestamp, newSQSAPIError(http.StatusBadRequest, sqsErrQueueDoesNotExist, "queue does not exist")
	}
	if meta.Generation != handle.QueueGeneration {
		return nil, nil, nil, readTimestamp, newSQSAPIError(http.StatusBadRequest, sqsErrReceiptHandleInvalid, "receipt handle does not belong to this queue")
	}
	if err := validateReceiptHandleVersion(meta, handle); err != nil {
		return nil, nil, nil, readTimestamp, newSQSAPIError(http.StatusBadRequest, sqsErrReceiptHandleInvalid, "receipt handle is not valid for this queue")
	}
	dataKey := sqsMsgDataKeyDispatch(meta, queueName, handle.Partition, handle.QueueGeneration, handle.MessageIDHex)
	raw, err := s.getSQSAt(ctx, dataKey, readTS)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return nil, nil, nil, readTimestamp, newSQSAPIError(http.StatusBadRequest, sqsErrReceiptHandleInvalid, "message not found")
		}
		return nil, nil, nil, readTimestamp, errors.WithStack(err)
	}
	rec, err := decodeSQSMessageRecord(raw)
	if err != nil {
		return nil, nil, nil, readTimestamp, errors.WithStack(err)
	}
	if !bytes.Equal(rec.CurrentReceiptToken, handle.ReceiptToken) {
		return nil, nil, nil, readTimestamp, newSQSAPIError(http.StatusBadRequest, sqsErrInvalidReceiptHandle, "receipt handle token does not match")
	}
	return meta, rec, dataKey, readTimestamp, nil
}

// ------------------------ small helpers ------------------------

func sqsMD5Hex(body []byte) string {
	sum := md5.Sum(body) //nolint:gosec // AWS-specified ETag hashing, not a crypto primitive.
	return hex.EncodeToString(sum[:])
}

// md5OfAttributesHex computes the AWS-canonical MD5 over a
// MessageAttributes map.
//
// Wire format (binary, hashed in this exact order):
//
//	for each name in sorted(names):
//	  uint32be(len(name))         + name
//	  uint32be(len(dataType))     + dataType
//	  byte(0x01) for String/Number, byte(0x02) for Binary
//	  for String/Number: uint32be(len(stringValue)) + stringValue
//	  for Binary       : uint32be(len(binaryValue)) + binaryValue
//
// AWS SDKs (and `aws sqs` since CLI v2) verify this hash on
// SendMessage / SendMessageBatch responses; a non-matching value makes
// every send call fail with MessageAttributeMD5Mismatch, so the
// algorithm is part of the wire contract, not an implementation
// detail.
// AWS canonical-MD5 wire format constants.
const (
	// sqsAttributeBaseTypeBinary is the canonical name AWS expects for
	// the Binary base type; suffix-extended forms ("Binary.gzipped")
	// share the same type byte.
	sqsAttributeBaseTypeBinary = "Binary"
	sqsAttributeBaseTypeString = "String"
	sqsAttributeBaseTypeNumber = "Number"
	// sqsAttributeTransportByteString applies to String and Number;
	// sqsAttributeTransportByteBinary applies to Binary.
	sqsAttributeTransportByteString = byte(0x01)
	sqsAttributeTransportByteBinary = byte(0x02)
)

func md5OfAttributesHex(attrs map[string]sqsMessageAttributeValue) string {
	if len(attrs) == 0 {
		return ""
	}
	names := make([]string, 0, len(attrs))
	for k := range attrs {
		names = append(names, k)
	}
	sort.Strings(names)
	var buf bytes.Buffer
	for _, name := range names {
		v := attrs[name]
		writeMD5Length(&buf, name)
		buf.WriteString(name)
		writeMD5Length(&buf, v.DataType)
		buf.WriteString(v.DataType)
		if attributeTypeIsBinary(v.DataType) {
			buf.WriteByte(sqsAttributeTransportByteBinary)
			writeMD5LengthBytes(&buf, v.BinaryValue)
			buf.Write(v.BinaryValue)
		} else {
			buf.WriteByte(sqsAttributeTransportByteString)
			writeMD5Length(&buf, v.StringValue)
			buf.WriteString(v.StringValue)
		}
	}
	return sqsMD5Hex(buf.Bytes())
}

func writeMD5Length(b *bytes.Buffer, s string) {
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], safeUint32Len(len(s)))
	b.Write(lenBuf[:])
}

func writeMD5LengthBytes(b *bytes.Buffer, p []byte) {
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], safeUint32Len(len(p)))
	b.Write(lenBuf[:])
}

// safeUint32Len narrows an int length into a uint32 with an explicit
// gate. AWS's canonical MD5 spec uses a 4-byte length prefix, so any
// payload over 4 GiB is malformed by definition; wrapping the cast
// silently would corrupt the hash, so we clamp to the max value.
func safeUint32Len(n int) uint32 {
	if n < 0 {
		return 0
	}
	const max = int(^uint32(0))
	if n > max {
		return ^uint32(0)
	}
	return uint32(n)
}

// attributeTypeIsBinary returns true when the AWS DataType (which may
// carry a custom suffix after a `.`) declares a Binary payload.
func attributeTypeIsBinary(dataType string) bool {
	base := dataType
	if i := strings.Index(dataType, "."); i >= 0 {
		base = dataType[:i]
	}
	return base == sqsAttributeBaseTypeBinary
}

// validateMessageAttributes enforces the AWS rules a client expects to
// see:
//
//   - DataType must start with String, Number, or Binary; a custom
//     suffix `<Base>.<custom>` is allowed.
//   - String / Number attributes carry a non-empty StringValue; Binary
//     attributes carry a non-empty BinaryValue.
//   - At most 10 message attributes per send call.
//
// Returning the AWS error shape early lets the SDK MD5 verification
// path stay clean: by the time we hash the map we know every entry is
// well-formed.
func validateMessageAttributes(attrs map[string]sqsMessageAttributeValue) error {
	const maxAttrs = 10
	if len(attrs) > maxAttrs {
		return newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue,
			"MessageAttributes is limited to 10 entries per call")
	}
	for name, v := range attrs {
		if err := validateOneMessageAttribute(name, v); err != nil {
			return err
		}
	}
	return nil
}

func validateOneMessageAttribute(name string, v sqsMessageAttributeValue) error {
	if name == "" {
		return newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue,
			"MessageAttribute name must be non-empty")
	}
	if v.DataType == "" {
		return newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue,
			"MessageAttribute "+name+" missing DataType")
	}
	base := v.DataType
	if i := strings.Index(v.DataType, "."); i >= 0 {
		base = v.DataType[:i]
	}
	return validateMessageAttributeValuePair(name, base, v)
}

// validateMessageAttributeValuePair enforces "exactly one value field
// populated, matching the DataType" on a MessageAttributeValue. AWS
// rejects an attribute that carries both StringValue and BinaryValue
// (or that carries the wrong one for its DataType); without these
// guards a malformed client could persist bytes into the record that
// then round-trip on ReceiveMessage, producing mismatched MD5 hashes
// downstream. Pulled out of validateOneMessageAttribute so that
// function stays under the cyclop budget.
func validateMessageAttributeValuePair(name, base string, v sqsMessageAttributeValue) error {
	switch base {
	case sqsAttributeBaseTypeString, sqsAttributeBaseTypeNumber:
		if v.StringValue == "" {
			return newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue,
				"MessageAttribute "+name+" requires StringValue")
		}
		if len(v.BinaryValue) > 0 {
			return newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue,
				"MessageAttribute "+name+" must not include BinaryValue for "+base+" type")
		}
	case sqsAttributeBaseTypeBinary:
		if len(v.BinaryValue) == 0 {
			return newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue,
				"MessageAttribute "+name+" requires BinaryValue")
		}
		if v.StringValue != "" {
			return newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue,
				"MessageAttribute "+name+" must not include StringValue for Binary type")
		}
	default:
		return newSQSAPIError(http.StatusBadRequest, sqsErrInvalidAttributeValue,
			"MessageAttribute "+name+" has unsupported DataType "+v.DataType)
	}
	return nil
}
