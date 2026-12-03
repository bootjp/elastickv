package server

import (
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVersionCASReaderFloorColdRestart(t *testing.T) {
	t.Setenv("ELASTICKV_RAFT_SNAPSHOT_COUNT", "1")
	base := t.TempDir()
	identities := multiEnablementIdentities(t, base)
	processes := startVersionCASStressCluster(t, base, identities)
	defer func() { multiEnablementStop(t, processes) }()
	leader := multiEnablementLeader(t, processes)
	before, err := store.GetVersionAt(t.Context(), leader.runtime.Store, []byte("protected-key"), ^uint64(0))
	require.NoError(t, err)
	for _, process := range processes {
		require.Eventually(t, func() bool {
			return process.runtime.Engine.Status().LastSnapshotIndex >= process.runtime.Engine.Status().AppliedIndex
		}, bootstrapE2EWaitTimeout, 10*time.Millisecond)
	}
	multiEnablementStop(t, processes)
	processes = multiEnablementStart(t, base, identities, true)
	for _, process := range processes {
		require.Eventually(t, process.runtime.PublicReady, bootstrapE2EWaitTimeout, 10*time.Millisecond)
		native, ok := process.runtime.StateMachine.(interface{ NativeGroupIdentity() raftbootstrap.Identity })
		require.True(t, ok)
		// The restarted owner is live: its status and durable projection can
		// advance between reads. Require a consistent observed boundary.
		var policy raftbootstrap.PolicyRecord
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			var policyErr error
			policy, policyErr = kv.LoadAppliedBootstrapPolicy(t.Context(), process.runtime.Store,
				native.NativeGroupIdentity(), process.runtime.Engine.Status().AppliedIndex)
			assert.NoError(c, policyErr)
		}, bootstrapE2EWaitTimeout, bootstrapE2EWaitInterval)
		require.Equal(t, raftbootstrap.PolicyAdoptionVersion, policy.Version)
		active, err := kv.MigrationVersionRetirementEnabled(t.Context(), process.runtime.Store)
		require.NoError(t, err)
		require.True(t, active)
		after, err := store.GetVersionAt(t.Context(), process.runtime.Store, []byte("protected-key"), ^uint64(0))
		require.NoError(t, err)
		require.Equal(t, before, after)
	}
}
