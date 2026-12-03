package adapter

import (
	"bytes"
	"context"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	json "github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

type sqsSendRejectingProposer struct{}

func (sqsSendRejectingProposer) Propose(context.Context, []byte) (*raftengine.ProposalResult, error) {
	return &raftengine.ProposalResult{CommitIndex: 7, Response: store.ErrWriteConflict}, nil
}

func (p sqsSendRejectingProposer) ProposeAdmin(ctx context.Context, data []byte) (*raftengine.ProposalResult, error) {
	return p.Propose(ctx, data)
}

func certifiedSQSSendConflict(t *testing.T) error {
	t.Helper()
	manager := kv.NewTransactionWithProposer(sqsSendRejectingProposer{})
	t.Cleanup(manager.Close)
	_, err := manager.Commit(t.Context(), []*pb.Request{{IsTxn: true, Ts: 1,
		Mutations: []*pb.Mutation{{Op: pb.Op_PUT, Key: []byte("message"), Value: []byte("value")}},
	}})
	require.ErrorIs(t, err, store.ErrWriteConflict)
	require.True(t, kv.IsCertifiedOnePhaseConflict(err))
	return err
}

type sqsStandardSendCoordinator struct {
	stubAdapterCoordinator
	firstError error
	requests   []*kv.OperationGroup[kv.OP]
	beforeFail func()
}

func (c *sqsStandardSendCoordinator) Dispatch(_ context.Context, req *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	c.requests = append(c.requests, req)
	if len(c.requests) == 1 {
		if c.beforeFail != nil {
			c.beforeFail()
		}
		return nil, c.firstError
	}
	return &kv.CoordinateResponse{}, nil
}

func TestSQSStandardSendRetriesCertifiedConflict(t *testing.T) {
	t.Parallel()
	for _, protocol := range []string{"core", "json", "query"} {
		t.Run(protocol, func(t *testing.T) {
			t.Parallel()
			st := store.NewMVCCStore()
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			seedStandardQueue(t, st)
			coord := &sqsStandardSendCoordinator{firstError: certifiedSQSSendConflict(t)}
			coord.beforeFail = func() {
				meta := &sqsQueueMeta{Name: "q", Generation: 2, MaximumMessageSize: 262144, DelaySeconds: 60}
				body, err := encodeSQSQueueMeta(meta)
				require.NoError(t, err)
				require.NoError(t, st.PutAt(t.Context(), sqsQueueMetaKey("q"), body, 100, 0))
			}
			server := NewSQSServer(nil, st, coord)
			input := sqsSendMessageInput{QueueUrl: "http://localhost/q", MessageBody: "one"}
			var out map[string]string
			switch protocol {
			case "core":
				var err error
				out, err = server.sendMessageCore(t.Context(), "q", input)
				require.NoError(t, err)
			case "json":
				body, err := json.Marshal(input)
				require.NoError(t, err)
				request := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
				response := httptest.NewRecorder()
				server.sendMessage(response, request)
				require.Equal(t, http.StatusOK, response.Code, response.Body.String())
				require.NoError(t, json.Unmarshal(response.Body.Bytes(), &out))
			default:
				request := httptest.NewRequest(http.MethodPost, "/", nil)
				response := httptest.NewRecorder()
				server.handleQuerySendMessage(response, request, url.Values{
					"QueueUrl": {input.QueueUrl}, "MessageBody": {input.MessageBody},
				})
				require.Equal(t, http.StatusOK, response.Code, response.Body.String())
				var envelope struct {
					MessageID string `xml:"SendMessageResult>MessageId"`
				}
				require.NoError(t, xml.Unmarshal(response.Body.Bytes(), &envelope))
				out = map[string]string{sqsFieldMessageID: envelope.MessageID}
			}
			require.Len(t, coord.requests, 2)
			retried := coord.requests[1]
			require.Equal(t, uint64(100), retried.StartTS)
			require.Equal(t, [][]byte{sqsQueueMetaKey("q"), sqsQueueGenKey("q")}, retried.ReadKeys)
			record, err := decodeSQSMessageRecord(retried.Elems[0].Value)
			require.NoError(t, err)
			require.Equal(t, out[sqsFieldMessageID], record.MessageID)
			require.Equal(t, int64(60_000), record.AvailableAtMillis-record.SendTimestampMillis)
			require.Equal(t, sqsMsgDataKeyDispatch(&sqsQueueMeta{}, "q", 0, 2, record.MessageID), retried.Elems[0].Key)
		})
	}
}

func TestSQSStandardSendDoesNotRetryUnprovenConflict(t *testing.T) {
	t.Parallel()
	certified := certifiedSQSSendConflict(t)
	for name, failure := range map[string]error{
		"raw conflict":  store.ErrWriteConflict,
		"lost reply":    io.EOF,
		"mixed verdict": errors.Join(certified, io.EOF),
		"unknown":       kv.ErrTransactionOutcomeUnknown,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			st := store.NewMVCCStore()
			t.Cleanup(func() { require.NoError(t, st.Close()) })
			seedStandardQueue(t, st)
			coord := &sqsStandardSendCoordinator{firstError: failure}
			server := NewSQSServer(nil, st, coord)
			_, err := server.sendMessageCore(t.Context(), "q", sqsSendMessageInput{MessageBody: "one"})
			require.Error(t, err)
			require.Len(t, coord.requests, 1)
		})
	}
}

func TestSQSStandardSendRevalidatesSizeAfterCertifiedConflict(t *testing.T) {
	t.Parallel()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	seedStandardQueue(t, st)
	coord := &sqsStandardSendCoordinator{firstError: certifiedSQSSendConflict(t)}
	coord.beforeFail = func() {
		meta := &sqsQueueMeta{Name: "q", Generation: 1, MaximumMessageSize: 2}
		body, err := encodeSQSQueueMeta(meta)
		require.NoError(t, err)
		require.NoError(t, st.PutAt(t.Context(), sqsQueueMetaKey("q"), body, 100, 0))
	}
	server := NewSQSServer(nil, st, coord)
	_, err := server.sendMessageCore(t.Context(), "q", sqsSendMessageInput{MessageBody: "one"})
	var apiErr *sqsAPIError
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, sqsErrMessageTooLong, apiErr.errorType)
	require.Len(t, coord.requests, 1)
}
