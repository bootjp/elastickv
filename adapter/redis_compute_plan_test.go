package adapter

import (
	"bytes"
	"strings"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestComputeReadPolicy(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{"", "!", "!redis|", "d|", "!a:", "a", "a:b:", ":", "foo:\n", strings.Repeat("a", 65) + ":"} {
		_, err := NewComputeReadPolicy(bad)
		require.Error(t, err, bad)
	}
	policy, err := NewComputeReadPolicy("cache:")
	require.NoError(t, err)
	plan := redisGetPlan([]byte("cache:\x00\xff!txn|bin"))
	require.NoError(t, policy.authorize(plan))
	require.Error(t, (ComputeReadPolicy{}).authorize(plan))
	require.Error(t, policy.authorize(nil))
	for _, denied := range []string{"cache", "other:x", "!redis|str|cache:key", "!dist|", "!txn|", "cache:" + strings.Repeat("x", ComputeMaxKeyBytes)} {
		require.Equal(t, codes.PermissionDenied, status.Code(policy.authorize(redisGetPlan([]byte(denied)))))
	}
	for i, probe := range plan.Probes {
		mutated := proto.CloneOf(plan)
		mutated.Probes[i].Key = []byte("!dist|secret")
		require.Equal(t, codes.PermissionDenied, status.Code(policy.authorize(mutated)), "probe %d", i)
		mutated.Probes[i].Key = probe.Key
		mutated.Probes[i].Kind = pb.ComputeProbe_UNSPECIFIED
		require.Error(t, policy.authorize(mutated))
		mutated.Probes[i].Kind = probe.Kind
		mutated.Probes[i].StopOnHit = !probe.StopOnHit
		require.Error(t, policy.authorize(mutated))
		mutated.Probes[i].StopOnHit = probe.StopOnHit
		mutated.Probes[i].SkipAfterHit = !probe.SkipAfterHit
		require.Error(t, policy.authorize(mutated))
	}
	plan.Owner = []byte("cache:other")
	require.Error(t, policy.authorize(plan))
	plan.Version++
	require.Equal(t, codes.FailedPrecondition, status.Code(policy.authorize(plan)))
	biggest := redisGetPlan(append([]byte("cache:"), bytes.Repeat([]byte{'x'}, ComputeMaxKeyBytes-len("cache:"))...))
	require.NoError(t, policy.authorize(biggest))
	require.Less(t, proto.Size(biggest), ComputeMaxRequestBytes)
}
