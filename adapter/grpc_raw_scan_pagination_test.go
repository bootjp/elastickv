package adapter

import (
	"fmt"
	"testing"

	kvstore "github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestRawScanAtPebblePrefixPagination(t *testing.T) {
	if !runWithRawKVScanLimit(t, "2") {
		return
	}
	ctx := t.Context()
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	const ts = 20
	for _, key := range []string{"0", "a", "a\x00", "a\x00\x00", "a\x00\x01", "a\xff", "b", "c", "d"} {
		require.NoError(t, st.PutAt(ctx, []byte(key), []byte("value:"+key), 10, 0))
	}
	require.NoError(t, st.DeleteAt(ctx, []byte("a\x00\x01"), ts))
	require.NoError(t, st.PutAt(ctx, []byte("a\x00\x02"), []byte("expired"), 10, ts))
	require.NoError(t, st.PutAt(ctx, []byte("a\x00"), []byte("newer"), ts+1, 0))
	require.NoError(t, st.PutAt(ctx, []byte("a\x00\x03"), []byte("future"), ts+1, 0))

	server := NewGRPCServer(kvstore.NewLeaderRoutedStore(st, nil), newLocalAdapterCoordinator(st))
	for _, tc := range []struct {
		name    string
		end     string
		reverse bool
		pages   [][]string
	}{
		{"forward", "d", false, [][]string{{"a", "a\x00"}, {"a\x00\x00", "a\xff"}, {"b", "c"}}},
		{"reverse", "d", true, [][]string{{"c", "b"}, {"a\xff", "a\x00\x00"}, {"a\x00", "a"}}},
		{"forward with prefix end", "a\x00\x01", false, [][]string{{"a", "a\x00"}, {"a\x00\x00"}}},
		{"reverse with prefix end", "a\x00\x01", true, [][]string{{"a\x00\x00", "a\x00"}, {"a"}}},
	} {
		for _, keysOnly := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/keys_only=%t", tc.name, keysOnly), func(t *testing.T) {
				req := &pb.RawScanAtRequest{
					StartKey: []byte("a"), EndKey: []byte(tc.end), Limit: 2,
					Ts: ts, Reverse: tc.reverse, KeysOnly: keysOnly,
				}
				checkRawScanPages(t, server, req, tc.pages)
			})
		}
	}
}

func checkRawScanPages(t *testing.T, server *GRPCServer, req *pb.RawScanAtRequest, pages [][]string) {
	t.Helper()
	for i, want := range pages {
		page, err := server.RawScanAt(t.Context(), req)
		require.NoError(t, err)
		require.Len(t, page.GetKv(), len(want), "page %d", i+1)
		for j, pair := range page.GetKv() {
			require.Equal(t, []byte(want[j]), pair.GetKey(), "page %d, row %d", i+1, j+1)
			if req.GetKeysOnly() {
				require.Empty(t, pair.GetValue())
			} else {
				require.Equal(t, []byte("value:"+want[j]), pair.GetValue())
			}
		}
		require.NotNil(t, page.HasNext)
		require.Equal(t, i+1 < len(pages), page.GetHasNext(), "page %d", i+1)
		if !page.GetHasNext() {
			return
		}
		last := page.GetKv()[len(page.GetKv())-1].GetKey()
		if req.GetReverse() {
			req.EndKey = last
		} else {
			req.StartKey = append(append([]byte(nil), last...), 0)
		}
	}
}
