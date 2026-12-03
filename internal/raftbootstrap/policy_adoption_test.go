package raftbootstrap

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAdoptionReaderFloorRoundTripAndSessionDomain(t *testing.T) {
	policy := policyFixture(t)
	policy.Reservation = nil
	policy.Version = PolicyAdoptionVersion
	encoded, err := MarshalPolicyRecord(policy)
	require.NoError(t, err)
	restored, err := ParsePolicyRecord(encoded)
	require.NoError(t, err)
	require.Equal(t, PolicyAdoptionVersion, restored.Version)
	reencoded, err := MarshalPolicyRecord(restored)
	require.NoError(t, err)
	require.Equal(t, encoded, reencoded)
	digest, err := PolicyDigest(restored)
	require.NoError(t, err)
	for _, version := range []uint32{PolicyVersion, PolicyRetirementVersion} {
		old := restored
		old.Version = version
		oldDigest, err := PolicyDigest(old)
		require.NoError(t, err)
		require.NotEqual(t, oldDigest, digest)
	}
}
