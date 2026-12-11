package main

import (
	"bytes"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/kv"
	"github.com/stretchr/testify/require"
)

func TestRedisTxnCleanupRequiresExplicitApply(t *testing.T) {
	common := []string{"--endpoints", "127.0.0.1:19000", "--admin-token-file", "token", "--group", "1", "--plan", "review.json"}
	_, _, err := parseTxnCleanupFlags(common, io.Discard)
	require.Error(t, err)
	_, _, err = parseTxnCleanupFlags(append(common, "--apply"), io.Discard)
	require.Error(t, err)
	_, _, err = parseTxnCleanupFlags(append(common, "--plan-sha256", "reviewed"), io.Discard)
	require.Error(t, err)
	opts, _, err := parseTxnCleanupFlags(append(common, "--apply", "--plan-sha256", "reviewed"), io.Discard)
	require.NoError(t, err)
	require.True(t, opts.apply)
	_, _, err = parseTxnCleanupFlags(append(common, "--apply", "--plan-sha256", "reviewed", "--protect-prefix", "namespace:"), io.Discard)
	require.Error(t, err)
	opts, keys, err := parseTxnCleanupFlags(append(common, "--keys", "suspects.hex"), io.Discard)
	require.NoError(t, err)
	require.False(t, opts.apply)
	require.Equal(t, "suspects.hex", keys)
}

func TestRedisTxnCleanupAcceptsMaximumHexBatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.hex")
	var content bytes.Buffer
	for i := range kv.MaxRedisTxnCleanupBatch {
		key := bytes.Repeat([]byte{byte(i)}, kv.MaxRedisTxnCleanupKeyBytes)
		content.WriteString(hex.EncodeToString(key))
		content.WriteString("\r\n")
	}
	require.NoError(t, os.WriteFile(path, content.Bytes(), 0600))
	keys, err := readTxnCleanupKeys(path)
	require.NoError(t, err)
	require.Len(t, keys, kv.MaxRedisTxnCleanupBatch)
	require.Len(t, keys[0], kv.MaxRedisTxnCleanupKeyBytes)
}
