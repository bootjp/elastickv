package adapter

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

func TestSQSQueryInternalErrorLogsCauseWithoutExposingIt(t *testing.T) {
	var logs lockedLogBuffer
	prior := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prior) })
	privateCause := "private storage detail /data/pebble-00017"
	response := httptest.NewRecorder()
	writeSQSQueryError(response, errors.New(privateCause))
	require.Equal(t, http.StatusInternalServerError, response.Code)
	require.Contains(t, response.Body.String(), "<Message>internal error</Message>")
	require.NotContains(t, response.Body.String(), privateCause)
	require.NotContains(t, response.Header().Get("x-amzn-ErrorType"), privateCause)
	logs.mu.Lock()
	defer logs.mu.Unlock()
	require.Contains(t, logs.buf.String(), privateCause)
}
