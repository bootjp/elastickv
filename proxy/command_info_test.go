package proxy

import (
	"bytes"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/redcon"
)

func TestCommandMetadataRESP(t *testing.T) {
	t.Parallel()
	flags := []any{"RO", "access"}
	mixed := []any{"RO", int64(1)}
	const status = "*2\r\n+RO\r\n+access\r\n"
	const fallback = "*2\r\n$2\r\nRO\r\n:1\r\n"
	const key = "$1\r\nk\r\n"
	const infoPrefix = "*1\r\n*3\r\n$3\r\nget\r\n:2\r\n"
	const keyPair = "*1\r\n*2\r\n" + key
	for _, tc := range []struct {
		name  string
		write func(respWriter, any, error)
		value any
		err   error
		want  string
	}{
		{"info flags", writeCommandInfoResponse, []any{[]any{"get", int64(2), flags}}, nil, infoPrefix + status},
		{"mixed flags", writeCommandInfoResponse, []any{[]any{"get", int64(2), mixed}}, nil, infoPrefix + fallback},
		{"missing entry", writeCommandInfoResponse, []any{nil, "k"}, nil, "*2\r\n$-1\r\n" + key},
		{"nil", writeCommandInfoResponse, nil, nil, "$-1\r\n"},
		{"nil array", writeCommandInfoResponse, []any(nil), nil, "*0\r\n"},
		{"not an array", writeCommandInfoResponse, "k", nil, key},
		{"key flags", writeCommandGetKeysAndFlagsResponse, []any{[]any{"k", flags}}, nil, keyPair + status},
		{"key mixed", writeCommandGetKeysAndFlagsResponse, []any{[]any{"k", mixed}}, nil, keyPair + fallback},
		{"not a pair", writeCommandGetKeysAndFlagsResponse, []any{"k", []any{"k"}, []any{"k", nil, "k"}}, nil, "*3\r\n" + key + "*1\r\n" + key + "*3\r\n" + key + "$-1\r\n" + key},
		{"empty array", writeCommandGetKeysAndFlagsResponse, []any{}, nil, "*0\r\n"},
		{"info error", writeCommandInfoResponse, flags, errors.New("upstream"), "-ERR upstream\r\n"},
		{"key error", writeCommandGetKeysAndFlagsResponse, flags, errors.New("upstream"), "-ERR upstream\r\n"},
		{"docs flags", writeCommandDocsResponse, []any{"doc_flags", flags}, nil, "*2\r\n$9\r\ndoc_flags\r\n" + status},
		{"docs mixed", writeCommandDocsResponse, []any{"flags", mixed}, nil, "*2\r\n$5\r\nflags\r\n" + fallback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			w := redcon.NewWriter(&buf)
			tc.write(w, tc.value, tc.err)
			require.NoError(t, w.Flush())
			require.Equal(t, tc.want, buf.String())
		})
	}
}

func TestCommandMetadataNestedRESP(t *testing.T) {
	t.Parallel()
	spec := []any{"flags", []any{"RO"}, "other", []any{"flags", []any{"RW"}}, "odd"}
	sub := []any{"sub", int64(1), []any{"fast"}}
	entry := []any{"cmd", int64(3), []any{}, int64(1), int64(1), int64(1), []any{"@read"}, []any{"tip"}, []any{spec}, []any{sub}}
	var buf bytes.Buffer
	w := redcon.NewWriter(&buf)
	writeCommandInfoResponse(w, []any{entry}, nil)
	require.NoError(t, w.Flush())
	const want = "*1\r\n*10\r\n$3\r\ncmd\r\n:3\r\n*0\r\n:1\r\n:1\r\n:1\r\n*1\r\n+@read\r\n*1\r\n+tip\r\n" +
		"*1\r\n*5\r\n$5\r\nflags\r\n*1\r\n+RO\r\n$5\r\nother\r\n*2\r\n$5\r\nflags\r\n*1\r\n+RW\r\n$3\r\nodd\r\n" +
		"*1\r\n*3\r\n$3\r\nsub\r\n:1\r\n*1\r\n+fast\r\n"
	require.Equal(t, want, buf.String())
}
