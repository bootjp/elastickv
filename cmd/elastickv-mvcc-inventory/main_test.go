package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInventoryFailureOutput(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	target := filepath.Join(dir, "private-artifact-name")
	var out bytes.Buffer
	require.Equal(t, 2, run(t.Context(), nil, &out))
	out.Reset()
	require.Equal(t, 1, run(t.Context(), []string{"--raft-data-dir", target}, &out))
	var report struct {
		Version  int      `json:"version"`
		Blockers []string `json:"blockers"`
		External []string `json:"external_checks"`
	}
	require.NoError(t, json.Unmarshal(out.Bytes(), &report))
	require.Equal(t, 1, report.Version)
	require.NotEmpty(t, report.Blockers)
	require.NotEmpty(t, report.External)
	require.NotContains(t, out.String(), target)
	require.NoDirExists(t, target)
	require.NoError(t, os.Mkdir(target, 0o700))
	out.Reset()
	require.Equal(t, 1, run(t.Context(), []string{"--raft-data-dir", target}, &out))
	entries, err := os.ReadDir(target)
	require.NoError(t, err)
	require.Empty(t, entries)
}
