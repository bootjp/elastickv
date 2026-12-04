package kv

import (
	"bytes"
	"context"
	"encoding/binary"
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

func TestReadRawScanPagesUsesOptionalContinuation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		hasNext       *bool
		lastKey       string
		wantKeys      []string
		wantPageReads int
	}{
		{name: "legacy full page", wantKeys: []string{"a", "b"}, wantPageReads: 2},
		{name: "explicit full last page", hasNext: new(false), wantKeys: []string{"a", "b"}, wantPageReads: 1},
		{name: "explicit next page", hasNext: new(true), lastKey: "c", wantKeys: []string{"a", "b", "c"}, wantPageReads: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			client := pagedRawScanClient{fetch: func(req *pb.RawScanAtRequest) (*pb.RawScanAtResponse, error) {
				if req.GetLimit() > 2 {
					return nil, rawKVScanOversize(2)
				}
				reads++
				if reads == 1 {
					return &pb.RawScanAtResponse{
						Kv:      []*pb.RawKVPair{{Key: []byte("a")}, {Key: []byte("b")}},
						HasNext: tc.hasNext,
					}, nil
				}
				require.Equal(t, []byte("b\x00"), req.GetStartKey())
				if tc.lastKey == "" {
					return &pb.RawScanAtResponse{}, nil
				}
				return &pb.RawScanAtResponse{
					Kv:      []*pb.RawKVPair{{Key: []byte(tc.lastKey)}},
					HasNext: new(false),
				}, nil
			}}
			page, err := readRawScanPages(t.Context(), client, &pb.RawScanAtRequest{Limit: 3, Ts: 10})
			require.NoError(t, err)
			require.Equal(t, tc.wantPageReads, reads)
			var keys []string
			for _, kvp := range page.GetKv() {
				keys = append(keys, string(kvp.GetKey()))
			}
			require.Equal(t, tc.wantKeys, keys)
		})
	}
}

func TestReadRawScanPagesContinuesWithEmptyEnd(t *testing.T) {
	t.Parallel()
	keys := make([]*pb.RawKVPair, DefaultRawKVScanLimit+1)
	for i := range keys {
		keys[i] = &pb.RawKVPair{Key: binary.BigEndian.AppendUint32(nil, uint32(i))}
	}
	last := keys[len(keys)-1:]
	client := pagedRawScanClient{fetch: func(req *pb.RawScanAtRequest) (*pb.RawScanAtResponse, error) {
		if len(req.GetStartKey()) == 0 {
			require.EqualValues(t, DefaultRawKVScanLimit, req.GetLimit())
			return &pb.RawScanAtResponse{Kv: keys[:len(keys)-1], HasNext: new(true)}, nil
		}
		require.EqualValues(t, 1, req.GetLimit())
		require.Equal(t, nextScanCursor(keys[len(keys)-2].GetKey()), req.GetStartKey())
		return &pb.RawScanAtResponse{Kv: last, HasNext: new(false)}, nil
	}}

	page, err := readRawScanPages(t.Context(), client, &pb.RawScanAtRequest{
		EndKey: []byte{}, Limit: int64(len(keys)), Ts: 10,
	})
	require.NoError(t, err)
	require.Len(t, page.GetKv(), len(keys))
	require.Equal(t, keys, page.GetKv())
	require.False(t, page.GetHasNext())
}
