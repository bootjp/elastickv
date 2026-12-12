package store

import (
	"bytes"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func TestV4RouteScanCandidateDoesNotRetainPage(t *testing.T) {
	route := []byte("route")
	key := LegacyListMetaDeltaKey(route, 20, 0)
	event := &v4.Event{RawKey: bytes.Clone(key), OriginalTS: 20, Kind: v4.Value, Payload: []byte("payload")}
	scan := &v4RouteScan{route: route, ts: 30}
	require.NoError(t, scan.visitPage([]*v4.Event{event}))
	require.NotNil(t, scan.candidate)
	require.NotSame(t, event, scan.candidate)
	require.Equal(t, key, scan.candidate.RawKey)
	require.Equal(t, []byte("payload"), scan.candidate.Payload)
	event.RawKey[0] ^= 1
	event.Payload[0] ^= 1
	require.Equal(t, key, scan.candidate.RawKey)
	require.Equal(t, []byte("payload"), scan.candidate.Payload)
}

func TestV4ReverseScanCandidateAllocationsDoNotScaleWithVersions(t *testing.T) {
	route := []byte("route")
	key := LegacyListMetaDeltaKey(route, 20, 0)
	events := make([]*v4.Event, 1000)
	for i := range events {
		events[i] = &v4.Event{RawKey: key, OriginalTS: uint64(len(events) - i), Kind: v4.Delete}
	}
	var scan v4RouteScan
	allocs := testing.AllocsPerRun(10, func() {
		scan = v4RouteScan{route: route, ts: 1001, reverse: true, keysOnly: true}
		if err := scan.visitPage(events); err != nil {
			panic(err)
		}
	})
	require.LessOrEqual(t, allocs, float64(10))
	require.NotNil(t, scan.candidate)
	require.Equal(t, uint64(len(events)), scan.candidate.OriginalTS)
}

func TestV4KeysOnlyScanDoesNotCopyDiscardedPayloads(t *testing.T) {
	route := []byte("route")
	payload := bytes.Repeat([]byte{'v'}, listDeltaSizeBytes)
	events := make([]*v4.Event, 100)
	for i := range events {
		events[i] = &v4.Event{
			RawKey: LegacyListMetaDeltaKey(route, 20, uint32(i)), OriginalTS: 20,
			Kind: v4.Value, Payload: payload,
		}
	}
	var scan v4RouteScan
	allocs := testing.AllocsPerRun(10, func() {
		scan = v4RouteScan{route: route, ts: 30, keysOnly: true, emit: func([]byte, VersionedValue) error { return nil }}
		if err := scan.visitPage(events); err != nil {
			panic(err)
		}
	})
	require.LessOrEqual(t, allocs, float64(len(events)+10))
}

func TestV4KeysOnlyScanDoesNotCarryPagePayloads(t *testing.T) {
	route := []byte("route")
	payload := bytes.Repeat([]byte{'v'}, listDeltaSizeBytes)
	events := make([]*v4.Event, 100)
	for i := range events {
		events[i] = &v4.Event{
			RawKey: LegacyListMetaDeltaKey(route, 20, uint32(i)), OriginalTS: 20,
			Kind: v4.Value, Payload: payload,
		}
	}
	var scan v4RouteScan
	allocs := testing.AllocsPerRun(10, func() {
		scan = v4RouteScan{route: route, ts: 30, keysOnly: true, emit: func([]byte, VersionedValue) error { return nil }}
		for _, event := range events {
			if err := scan.visitPage([]*v4.Event{event}); err != nil {
				panic(err)
			}
		}
	})
	require.LessOrEqual(t, allocs, float64(len(events)+10))
	require.NotNil(t, scan.candidate)
	require.Nil(t, scan.candidate.Payload)
}
