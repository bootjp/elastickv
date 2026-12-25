package raftmembership

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

type registration struct{ calls int }

func (r *registration) PreAddMember(context.Context, string, string) error {
	r.calls++
	return nil
}

func TestPromotionStopsBeforeAddOnlyRegistration(t *testing.T) {
	t.Parallel()
	var checked []string
	check := func(name string) func(context.Context, string, string) error {
		return func(_ context.Context, id, address string) error {
			require.Equal(t, "learner", id)
			require.Equal(t, "learner:7001", address)
			checked = append(checked, name)
			return nil
		}
	}
	register := &registration{}
	gate := Gate{Check: check("namespace"), Next: Gate{Check: check("protocol"), Next: register}}
	require.NoError(t, gate.PreAddMember(t.Context(), "learner", "learner:7001"))
	require.Equal(t, []string{"namespace", "protocol"}, checked)
	require.Equal(t, 1, register.calls)
	checked = nil
	require.NoError(t, gate.PrePromoteMember(t.Context(), "learner", "learner:7001"))
	require.Equal(t, []string{"namespace", "protocol"}, checked)
	require.Equal(t, 1, register.calls)
}
