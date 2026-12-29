package adapter

import (
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSQSSendMessageResultWireFields(t *testing.T) {
	result := &sqsSendMessageResult{MessageID: "id", MD5OfMessageBody: "body"}
	w := httptest.NewRecorder()
	writeSQSJSON(w, result)
	var fields map[string]string
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &fields))
	require.Equal(t, map[string]string{sqsFieldMessageID: "id", sqsFieldMD5OfMessageBody: "body", sqsFieldMD5OfMessageAttributes: ""}, fields)
	w = httptest.NewRecorder()
	writeSQSQueryResponse(w, "SendMessage", result)
	body := w.Body.String()
	require.Contains(t, body, "<SendMessageResult>")
	require.Contains(t, body, "<MessageId>id</MessageId>")
	require.Contains(t, body, "<MD5OfMessageBody>body</MD5OfMessageBody>")
	require.NotContains(t, body, "MD5OfMessageAttributes")
	require.NotContains(t, body, "SequenceNumber")

	result.MD5OfMessageAttributes = "attrs"
	result.SequenceNumber = "18446744073709551615"
	w = httptest.NewRecorder()
	writeSQSJSON(w, result)
	require.JSONEq(t, `{"MessageId":"id","MD5OfMessageBody":"body","MD5OfMessageAttributes":"attrs","SequenceNumber":"18446744073709551615"}`, w.Body.String())
	w = httptest.NewRecorder()
	writeSQSQueryResponse(w, "SendMessage", result)
	require.Contains(t, w.Body.String(), "<MD5OfMessageAttributes>attrs</MD5OfMessageAttributes>")
	require.Contains(t, w.Body.String(), "<SequenceNumber>18446744073709551615</SequenceNumber>")
}
