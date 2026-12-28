package server

import (
	"testing"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestWriteConflictMonitorSourcesSkipMissingStores(t *testing.T) {
	t.Parallel()
	st := store.NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	rt := &clusterbootstrap.GroupRuntime{GroupRuntime: &noderuntime.GroupRuntime{Store: st, Spec: noderuntime.GroupSpec{ID: 11}}}
	empty := &clusterbootstrap.GroupRuntime{GroupRuntime: &noderuntime.GroupRuntime{}}
	got := writeConflictMonitorSources([]*clusterbootstrap.GroupRuntime{nil, empty, rt})
	require.Len(t, got, 1)
	require.Equal(t, uint64(11), got[0].GroupID)
	require.Equal(t, "11", got[0].GroupIDStr)
	require.Same(t, st, got[0].Source)
}
