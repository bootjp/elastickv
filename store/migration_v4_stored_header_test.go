package store

import (
	"bytes"
	"crypto/sha256"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func TestV4StoredHeaderBinding(t *testing.T) {
	for _, bounds := range [][2]string{{"", ""}, {"", "m"}, {"m", ""}, {"d", "m"}} {
		h := projectionHeader(bounds[0], bounds[1], 5, 30)
		h.JobID, h.OwnershipGeneration = 17, "held"
		job, envelope := v4StageFixture(t, h)
		raw, id, bracket := v4.StoredJobHeader(envelope)
		require.Equal(t, job.headerDigest, sha256.Sum256(raw))
		require.Equal(t, h.JobID, id)
		require.Equal(t, h.BracketID, bracket)
		for _, bad := range [][]byte{envelope[:len(envelope)-1], bytes.Repeat(envelope, 2)} {
			got, _, _ := v4.StoredJobHeader(bad)
			require.Nil(t, got)
		}
		h.BracketID++
		reads := 0
		_, err := readV4StoredProfile(func([]byte) ([]byte, error) {
			reads++
			return envelope, nil
		}, v4JobKey(h))
		require.ErrorIs(t, err, errV4Stream)
		require.Equal(t, 1, reads)
	}
}
