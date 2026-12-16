package main

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVersionReadWithoutRequestedMetadata(t *testing.T) {
	client, backend := fixture(t, apiTransactional)
	require.NoError(t, backend.put([]byte("17")))
	req := request{Op: "version-read", Key: "key"}
	got := client.invoke(t.Context(), req)
	require.Equal(t, response{Type: outcomeOK, Value: int64(17), Error: "server returned no version metadata"}, got)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	got = client.invoke(ctx, req)
	require.Equal(t, outcomeInfo, got.Type)
	require.NotEmpty(t, got.Error)
}
