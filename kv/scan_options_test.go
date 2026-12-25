package kv

import (
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/stretchr/testify/require"
)

func TestScanOptionsRouteCopy(t *testing.T) {
	original := newScanOptions([]byte("a"), nil, 3, 17)
	original.routeStart, original.routeEnd = []byte("logical-a"), []byte("logical-z")
	original.routeVersion = 42
	route := distribution.Route{Start: []byte("c"), End: []byte("m")}
	local := original.reversed().withRouting(true, 41).forRoute(route)
	require.Equal(t, original.scanReadFence, local.scanReadFence)
	require.Equal(t, scanRange{start: route.Start, end: route.End, limit: 3}, local.scanRange)
	require.True(t, local.reverse)
	require.False(t, original.reverse)
	require.Equal(t, []byte("a"), original.start)
	require.Nil(t, original.end)
	require.Equal(t, original, original.forRoute(route))
	require.Equal(t, uint64(43), original.withRouting(true, 43).routeVersion)
}

func TestScanOptionsEmptyEnd(t *testing.T) {
	opts := newScanOptions(nil, []byte{}, 1, 5).withRouting(true, 1)
	require.NotNil(t, opts.forRoute(distribution.Route{}).end)
	require.Equal(t, []byte{}, opts.forRoute(distribution.Route{End: []byte("z")}).end)
	unbounded := newScanOptions(nil, nil, 1, 5).withRouting(true, 1)
	require.Nil(t, unbounded.forRoute(distribution.Route{}).end)
	require.Equal(t, []byte{}, unbounded.forRoute(distribution.Route{End: []byte{}}).end)
}
