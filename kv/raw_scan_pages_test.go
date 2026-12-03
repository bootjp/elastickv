package kv

import (
	"bytes"
	"context"
	"slices"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type pagedRawScanClient struct {
	pb.RawKVClient
	fetch func(*pb.RawScanAtRequest) (*pb.RawScanAtResponse, error)
}

func (c pagedRawScanClient) RawScanAt(_ context.Context, req *pb.RawScanAtRequest, _ ...grpc.CallOption) (*pb.RawScanAtResponse, error) {
	return c.fetch(req)
}

func TestReadRawScanPagesPreservesDirectionAndRouteFence(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		keys := []string{"a", "a\x00", "b", "c", "d", "e"}
		if reverse {
			slices.Reverse(keys)
		}
		var limits []int64
		client := pagedRawScanClient{fetch: func(req *pb.RawScanAtRequest) (*pb.RawScanAtResponse, error) {
			limits = append(limits, req.GetLimit())
			require.EqualValues(t, 19, req.GetTs())
			require.EqualValues(t, 3, req.GetGroupId())
			require.EqualValues(t, 4, req.GetReadRouteVersion())
			require.True(t, req.GetRouteBoundsPresent())
			require.Equal(t, []byte("route-start"), req.GetRouteStart())
			require.Equal(t, []byte("route-end"), req.GetRouteEnd())
			require.True(t, req.GetKeysOnly())
			require.Equal(t, reverse, req.GetReverse())
			if req.GetLimit() > 2 {
				require.Equal(t, []byte("a"), req.GetStartKey())
				require.Equal(t, []byte("z"), req.GetEndKey())
				return nil, rawKVScanOversize(2)
			}
			out := &pb.RawScanAtResponse{}
			for _, key := range keys {
				if bytes.Compare([]byte(key), req.GetStartKey()) < 0 || bytes.Compare([]byte(key), req.GetEndKey()) >= 0 {
					continue
				}
				out.Kv = append(out.Kv, &pb.RawKVPair{Key: []byte(key)})
				if int64(len(out.Kv)) == req.GetLimit() {
					break
				}
			}
			return out, nil
		}}
		out, err := readRawScanPages(t.Context(), client, &pb.RawScanAtRequest{
			StartKey: []byte("a"), EndKey: []byte("z"), Limit: 5, Ts: 19, GroupId: 3,
			ReadRouteVersion: 4, RouteBoundsPresent: true, RouteStart: []byte("route-start"),
			RouteEnd: []byte("route-end"), KeysOnly: true, Reverse: reverse,
		})
		require.NoError(t, err)
		require.Len(t, out.GetKv(), 5)
		require.Equal(t, []int64{5, 2, 2, 1}, limits)
		for i, kvp := range out.GetKv() {
			require.Equal(t, keys[i], string(kvp.GetKey()))
		}
	}
}
