package adapter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type sqsSendConflictCoordinator struct {
	kv.Coordinator
	beforeFirst func()
	starts      []uint64
	firstError  error
}

func (c *sqsSendConflictCoordinator) Dispatch(ctx context.Context, req *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error) {
	c.starts = append(c.starts, req.StartTS)
	if len(c.starts) == 1 {
		c.beforeFirst()
		resp, err := c.Coordinator.Dispatch(ctx, req)
		c.firstError = err
		return resp, err
	}
	return c.Coordinator.Dispatch(ctx, req)
}

func TestSQSSendRetriesCertifiedApplyConflict(t *testing.T) {
	sharded, coord, _ := newSQSReceiptGroup(t)
	consumer := NewSQSServer(nil, sharded, coord)
	t.Cleanup(consumer.Stop)
	for _, protocol := range []string{"query", "json"} {
		t.Run(protocol, func(t *testing.T) {
			const body = "one message"
			_, err := consumer.createQueueCore(t.Context(), &sqsCreateQueueInput{QueueName: protocol})
			require.NoError(t, err)
			conflicting := &sqsSendConflictCoordinator{Coordinator: coord, beforeFirst: func() {
				err := consumer.setQueueAttributesCore(t.Context(), protocol, map[string]string{"MaximumMessageSize": "1024"})
				require.NoError(t, err)
			}}
			server := NewSQSServer(nil, sharded, conflicting)
			t.Cleanup(server.Stop)
			queue := "http://localhost/" + protocol
			response := httptest.NewRecorder()
			if protocol == "query" {
				request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(url.Values{
					"Action": {"SendMessage"}, "QueueUrl": {queue}, "MessageBody": {body},
				}.Encode()))
				request.Header.Set("Content-Type", sqsContentTypeQueryURLEncoded)
				server.handle(response, request)
			} else {
				request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"QueueUrl":"`+queue+`","MessageBody":"`+body+`"}`))
				request.Header.Set("Content-Type", sqsContentTypeJSON)
				request.Header.Set("X-Amz-Target", sqsSendMessageTarget)
				server.handle(response, request)
			}
			require.ErrorIs(t, conflicting.firstError, store.ErrWriteConflict)
			require.True(t, kv.IsCertifiedOnePhaseConflict(conflicting.firstError))
			require.Equal(t, http.StatusOK, response.Code, "%s", response.Body)
			require.Len(t, conflicting.starts, 2)
			require.Greater(t, conflicting.starts[1], conflicting.starts[0])
			messages, err := consumer.receiveMessageCore(t.Context(), protocol, sqsReceiveMessageInput{MaxNumberOfMessages: new(10)})
			require.NoError(t, err)
			require.Len(t, messages, 1)
			require.Equal(t, body, messages[0].Body)
		})
	}
}

func TestSQSSendRetryRechecksQueueLimit(t *testing.T) {
	sharded, coord, _ := newSQSReceiptGroup(t)
	consumer := NewSQSServer(nil, sharded, coord)
	t.Cleanup(consumer.Stop)
	_, err := consumer.createQueueCore(t.Context(), &sqsCreateQueueInput{QueueName: "q"})
	require.NoError(t, err)
	conflicting := &sqsSendConflictCoordinator{Coordinator: coord, beforeFirst: func() {
		err := consumer.setQueueAttributesCore(t.Context(), "q", map[string]string{"MaximumMessageSize": "1024"})
		require.NoError(t, err)
	}}
	producer := NewSQSServer(nil, sharded, conflicting)
	t.Cleanup(producer.Stop)
	_, err = producer.sendMessageCore(t.Context(), "q", sqsSendMessageInput{MessageBody: strings.Repeat("x", 1025)})
	var apiErr *sqsAPIError
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, sqsErrMessageTooLong, apiErr.errorType)
	require.True(t, kv.IsCertifiedOnePhaseConflict(conflicting.firstError))
	require.Len(t, conflicting.starts, 1)
}

func TestSQSSendDoesNotReplayUncertifiedConflict(t *testing.T) {
	sharded, coord, _ := newSQSReceiptGroup(t)
	consumer := NewSQSServer(nil, sharded, coord)
	t.Cleanup(consumer.Stop)
	_, err := consumer.createQueueCore(t.Context(), &sqsCreateQueueInput{QueueName: "q"})
	require.NoError(t, err)
	landed := &sqsLandedBatchCoordinator{Coordinator: coord}
	producer := NewSQSServer(nil, sharded, landed)
	t.Cleanup(producer.Stop)
	_, err = producer.sendMessageCore(t.Context(), "q", sqsSendMessageInput{MessageBody: "one message"})
	require.ErrorIs(t, err, store.ErrWriteConflict)
	require.False(t, kv.IsCertifiedOnePhaseConflict(err))
	require.Len(t, landed.attempts, 1)
	messages, err := consumer.receiveMessageCore(t.Context(), "q", sqsReceiveMessageInput{MaxNumberOfMessages: new(10)})
	require.NoError(t, err)
	require.Len(t, messages, 1)
	require.Equal(t, "one message", messages[0].Body)
}
