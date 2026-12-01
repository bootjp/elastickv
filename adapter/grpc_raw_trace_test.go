package adapter

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/bootjp/elastickv/internal/rawtrace"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
)

func TestRawGRPCTraceCorrelatesAckAndReadWithoutPayload(t *testing.T) {
	t.Setenv("ELASTICKV_RAW_TRACE", "1")
	var output bytes.Buffer
	server := &GRPCServer{log: slog.New(slog.NewJSONHandler(&output, nil))}
	key := []byte("private-key")
	value := []byte("private-value")
	server.traceRawPut(context.Background(), &pb.RawPutRequest{Key: key, Value: value},
		&pb.RawPutResponse{Success: true, CommitIndex: 584}, nil)
	server.traceRawGet(context.Background(), &pb.RawGetRequest{Key: key}, 12345,
		&pb.RawGetResponse{Exists: true, Value: value}, nil)
	require.NotContains(t, output.String(), string(key))
	require.NotContains(t, output.String(), string(value))
	lines := bytes.Split(bytes.TrimSpace(output.Bytes()), []byte("\n"))
	require.Len(t, lines, 2)
	var put, get map[string]any
	require.NoError(t, json.Unmarshal(lines[0], &put))
	require.NoError(t, json.Unmarshal(lines[1], &get))
	require.Equal(t, "raw put trace", put["msg"])
	require.Equal(t, "raw get trace", get["msg"])
	require.Equal(t, rawtrace.Fingerprint(key), put["key_fp"])
	require.Equal(t, put["key_fp"], get["key_fp"])
	require.Equal(t, rawtrace.Fingerprint(value), put["value_fp"])
	require.Equal(t, put["value_fp"], get["value_fp"])
	require.Equal(t, float64(584), put["commit_index"])
	require.Equal(t, true, put["ack"])
	require.Equal(t, float64(12345), get["read_ts"])
	require.Equal(t, true, get["exists"])

	output.Reset()
	t.Setenv("ELASTICKV_RAW_TRACE", "0")
	server.traceRawPut(context.Background(), &pb.RawPutRequest{Key: key, Value: value},
		&pb.RawPutResponse{Success: true, CommitIndex: 584}, nil)
	require.Empty(t, output.String())
}
