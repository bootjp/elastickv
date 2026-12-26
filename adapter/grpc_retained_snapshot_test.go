package adapter

import (
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/testutil/grpctest"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// A replacement client only knows the read timestamp. This exercises retained
// history across connections, without assuming the timestamp pins GC.
func TestRawGetRetainedSnapshotAcrossConnections(t *testing.T) {
	t.Parallel()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	addr := grpctest.Serve(t, func(s *grpc.Server) {
		pb.RegisterRawKVServer(s, NewGRPCServer(st, &stubAdapterCoordinator{}))
	})
	key := []byte{'k', 0, 0xff}
	value := []byte{0xff, 0, 'v'}
	require.NoError(t, st.PutAt(t.Context(), key, value, 10, 0))
	require.NoError(t, st.PutAt(t.Context(), []byte("empty"), []byte{}, 10, 0))
	require.NoError(t, st.PutAt(t.Context(), []byte("ttl"), value, 10, 20))

	type point struct {
		key    []byte
		exists bool
		value  []byte
	}
	read := func(t *testing.T, ts uint64, points []point) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		client := pb.NewRawKVClient(grpctest.Dial(t, addr))
		for _, p := range points {
			got, err := client.RawGet(ctx, &pb.RawGetRequest{Key: p.key, Ts: ts})
			require.NoError(t, err, "key %x at %d", p.key, ts)
			require.Equal(t, p.exists, got.GetExists(), "key %x at %d", p.key, ts)
			require.Equal(t, string(p.value), string(got.GetValue()), "key %x at %d", p.key, ts)
		}
	}
	before := []point{
		{key, true, value},
		{[]byte("empty"), true, nil},
		{[]byte("ttl"), true, value},
		{[]byte("late"), false, nil},
	}
	t.Run("original", func(t *testing.T) { read(t, 19, before) })

	require.NoError(t, st.DeleteAt(t.Context(), key, 20))
	require.NoError(t, st.PutAt(t.Context(), []byte("late"), value, 20, 0))
	t.Run("replacement", func(t *testing.T) { read(t, 19, before) })
	t.Run("boundary", func(t *testing.T) {
		read(t, 20, []point{
			{key, false, nil},
			{[]byte("empty"), true, nil},
			{[]byte("ttl"), false, nil},
			{[]byte("late"), true, value},
		})
	})
}
