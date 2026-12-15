package raftenginetest_test

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine/raftenginetest"
	"github.com/stretchr/testify/require"
)

func TestStateMachineRestore(t *testing.T) {
	fsm := &raftenginetest.TestStateMachine{}
	fsm.Apply([]byte("original"))
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"unbacked-count", []byte("snapshot bytes")},
		{"unbacked-length", []byte{0, 0, 0, 1, 0xff, 0xff, 0xff, 0xff}},
		{"truncated-second-item", []byte{0, 0, 0, 2, 0, 0, 0, 1, 'a', 0, 0, 0, 2, 'b'}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, fsm.Restore(bytes.NewReader(tc.data)))
			require.Equal(t, [][]byte{[]byte("original")}, fsm.Applied())
		})
	}
	source := &raftenginetest.TestStateMachine{}
	for _, item := range [][]byte{nil, []byte("one"), bytes.Repeat([]byte("two"), 2000)} {
		source.Apply(item)
	}
	snapshot, err := source.Snapshot()
	require.NoError(t, err)
	var buf bytes.Buffer
	_, err = snapshot.WriteTo(&buf)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())
	require.NoError(t, fsm.Restore(&buf))
	require.Equal(t, source.Applied(), fsm.Applied())
}
