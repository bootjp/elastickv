package adapter

import (
	"encoding/json"
	"encoding/xml"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSQSReceiveMessageWireFields(t *testing.T) {
	msg := &sqsReceivedMessage{MessageID: "id", ReceiptHandle: "receipt", MD5OfBody: "hash", Attributes: map[string]string{"SequenceNumber": "1"}}
	data, err := json.Marshal(msg)
	require.NoError(t, err)
	require.JSONEq(t, `{"MessageId":"id","ReceiptHandle":"receipt","Body":"","MD5OfBody":"hash","Attributes":{"SequenceNumber":"1"}}`, string(data))
	messages := []*sqsReceivedMessage{msg}
	raw, err := xml.Marshal(newQueryReceiveMessageResult(messages))
	require.NoError(t, err)
	require.NotContains(t, string(raw), "MessageAttribute")
	require.Contains(t, string(raw), "<MessageId>id</MessageId>")
	msg.MessageAttributes = map[string]sqsMessageAttributeValue{
		"z": {DataType: "Binary", BinaryValue: []byte{0, 255}},
		"a": {DataType: "String", StringValue: "text"},
	}
	msg.MD5OfMessageAttributes = md5OfAttributesHex(msg.MessageAttributes)
	data, err = json.Marshal(msg)
	require.NoError(t, err)
	require.Contains(t, string(data), `"BinaryValue":"AP8="`)
	require.Contains(t, string(data), `"MD5OfMessageAttributes":"`+msg.MD5OfMessageAttributes+`"`)
	raw, err = xml.Marshal(newQueryReceiveMessageResult(messages))
	require.NoError(t, err)
	require.Contains(t, string(raw), "<BinaryValue>AP8=</BinaryValue>")
	require.Contains(t, string(raw), "<MD5OfMessageAttributes>"+msg.MD5OfMessageAttributes+"</MD5OfMessageAttributes>")
	require.Equal(t, "a", newQueryReceiveMessageResult(messages).Messages[0].MessageAttributes[0].Name)
	raw, err = xml.Marshal(newQueryReceiveMessageResult(nil))
	require.NoError(t, err)
	require.Equal(t, "<ReceiveMessageResult></ReceiveMessageResult>", string(raw))
}
