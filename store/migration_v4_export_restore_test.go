package store

import (
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func exportRestoreReceipt(t *testing.T, role string) (uint64, []byte) {
	t.Helper()
	f := openParticipantFixture(t, "memory", t.TempDir(), role)
	p, _ := f.seedLayout(t, role, 5, true)
	raw, err := applyV4ParticipantPrepare(t.Context(), f, 9, p)
	require.NoError(t, err)
	return p.JobID, raw
}

func TestV4SourceCheckpointReplacement(t *testing.T) {
	jobID, receipt := exportRestoreReceipt(t, v4SourceRole)
	job := v4JobKey(&v4.JobHeader{JobID: jobID, BracketID: 43})
	key := string(v4MetadataKey(job, 'x', 0))
	image := func(c v4ExportCheckpoint) v4DataImage {
		raw, err := binary.Append(nil, binary.BigEndian, c)
		require.NoError(t, err)
		progress := v4SealProgress{Seed: c.Seed, Chain: c.Chain}
		require.NoError(t, progress.extend(testV4Codec, &v4.Page{Sequence: c.Sequence, Terminal: c.Next == [32]byte{}, OrderedEvents: &v4.Events{}}))
		state, err := binary.Append(nil, binary.BigEndian, progress)
		require.NoError(t, err)
		sum := sha256.Sum256(state)
		return memoryDataImage(map[string][]byte{key: raw, string(v4ParticipantKey(jobID)): receipt,
			string(v4MetadataKey(job, 'g', 0)): append(state, sum[:]...)})
	}
	prior := v4ExportCheckpoint{Sequence: 2, Seed: [32]byte{1}, Chain: [32]byte{2}, Page: [32]byte{3}, Next: [32]byte{4}}
	old := image(prior)
	empty := memoryDataImage(nil)
	require.NoError(t, old.verifyReplacement(empty))
	require.NoError(t, old.verifyReplacement(old))
	require.ErrorIs(t, empty.verifyReplacement(old), errV4Stream)

	for _, tc := range []struct {
		name string
		edit func(*v4ExportCheckpoint)
	}{
		{"backward", func(c *v4ExportCheckpoint) { c.Sequence-- }},
		{"changed seed on advance", func(c *v4ExportCheckpoint) { c.Sequence++; c.Seed[0]++ }},
		{"forked chain", func(c *v4ExportCheckpoint) { c.Chain[0]++ }},
		{"forked page", func(c *v4ExportCheckpoint) { c.Page[0]++ }},
		{"forked cursor", func(c *v4ExportCheckpoint) { c.Next[0]++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next := prior
			tc.edit(&next)
			require.ErrorIs(t, image(next).verifyReplacement(old), errV4Stream)
		})
	}
	terminal := prior
	terminal.Sequence += 3
	terminal.Next = [32]byte{}
	end := image(terminal)
	require.NoError(t, end.verifyReplacement(old))
	require.NoError(t, end.verifyReplacement(end))
	terminal.Sequence++
	require.ErrorIs(t, image(terminal).verifyReplacement(end), errV4Stream)
}

func TestV4SourceCheckpointCandidate(t *testing.T) {
	jobID, source := exportRestoreReceipt(t, v4SourceRole)
	_, target := exportRestoreReceipt(t, v4TargetRole)
	checkpoint := v4ExportCheckpoint{Sequence: 1, Seed: [32]byte{1}, Chain: [32]byte{2}, Page: [32]byte{3}}
	raw, err := binary.Append(nil, binary.BigEndian, checkpoint)
	require.NoError(t, err)
	key := func(job, bracket, seq uint64) string {
		return string(v4MetadataKey(v4JobKey(&v4.JobHeader{JobID: job, BracketID: bracket}), 'x', seq))
	}
	canonical := key(jobID, 43, 0)
	receipts := map[string][]byte{string(v4ParticipantKey(jobID)): source}
	for _, tc := range []struct {
		name, key string
		value     []byte
		control   map[string][]byte
	}{
		{"missing receipt", canonical, raw, nil},
		{"target receipt", canonical, raw, map[string][]byte{string(v4ParticipantKey(jobID)): target}},
		{"wrong receipt job", key(jobID+1, 43, 0), raw, map[string][]byte{string(v4ParticipantKey(jobID + 1)): source}},
		{"zero bracket", key(jobID, 0, 0), raw, receipts},
		{"nonzero key sequence", key(jobID, 43, 1), raw, receipts},
		{"short key", canonical[:len(canonical)-1], raw, receipts},
		{"long key", canonical + "x", raw, receipts},
		{"truncated value", canonical, raw[:len(raw)-1], receipts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := map[string][]byte{tc.key: tc.value}
			maps.Copy(rows, tc.control)
			require.Error(t, memoryDataImage(rows).verifyExportReplacement(memoryDataImage(nil)))
			require.Error(t, memoryDataImage(rows).verifyReplacement(memoryDataImage(nil)))
		})
	}
}
