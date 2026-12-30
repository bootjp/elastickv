package etcd

import (
	"bytes"
	"crypto/sha256"
	"hash"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWALParallelPhysicalWitnessMatchesSequential(t *testing.T) {
	previous := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(previous)
	end := int64(walParallelHashMinBytes + walParallelHashBufferBytes + 17)
	data := bytes.Repeat([]byte("physical WAL with native records and padding"), int(end)/16)
	path := filepath.Join(t.TempDir(), "0000000000000001-0000000000000002.wal")
	require.NoError(t, os.WriteFile(path, data, 0o600))
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, file.Close()) })

	seeded := func() hash.Hash {
		digest := sha256.New()
		_, _ = digest.Write([]byte("preceding segment witness"))
		return digest
	}
	for _, previousEnd := range []int64{walParallelHashMinBytes - 1, walParallelHashMinBytes, end - 1, end} {
		initial, prior, wantNext := seeded(), seeded(), seeded()
		require.NoError(t, hashSynchronizedWALSegment(prior, file, previousEnd))
		require.NoError(t, hashSynchronizedWALSegment(wantNext, file, end))
		gotPrior, err := hashMVCCWALSegmentBoundaries(initial, file, previousEnd, end)
		require.NoError(t, err)
		require.Equal(t, prior.Sum(nil), gotPrior.Sum(nil))
		require.Equal(t, wantNext.Sum(nil), initial.Sum(nil))
	}

	// Independent readers share the file, but never buffers or hash state.
	t.Run("concurrent", func(t *testing.T) {
		for _, name := range []string{"first", "second"} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				prior, next, got := seeded(), seeded(), seeded()
				require.NoError(t, hashSynchronizedWALSegment(prior, file, end-1))
				require.NoError(t, hashSynchronizedWALSegment(next, file, end))
				prev, err := hashMVCCWALSegmentBoundaries(got, file, end-1, end)
				require.NoError(t, err)
				require.Equal(t, prior.Sum(nil), prev.Sum(nil))
				require.Equal(t, next.Sum(nil), got.Sum(nil))
			})
		}
	})
	previousEnd := end - 1
	prior := seeded()
	require.NoError(t, hashSynchronizedWALSegment(prior, file, previousEnd))
	before := mvccWALRecoveryBoundary{LastRecordEnd: previousEnd, Physical: [sha256.Size]byte(prior.Sum(nil))}
	_, err = file.WriteAt([]byte{0}, int64(walParallelHashBufferBytes))
	require.NoError(t, err)
	require.ErrorContains(t, verifyAndHashMVCCWALSegment(seeded(), file, end, before), "previous WAL bytes differ")

	require.NoError(t, os.Truncate(path, end-2))
	_, err = hashMVCCWALSegmentBoundaries(sha256.New(), file, end-1, end)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	// An empty final chunk returns EOF from ReadFull, unlike a partial chunk.
	require.NoError(t, file.Truncate(walParallelHashMinBytes))
	_, err = hashMVCCWALSegmentBoundaries(sha256.New(), file, end-1, end)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}
