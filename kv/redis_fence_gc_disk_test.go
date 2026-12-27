//go:build unix

package kv

import (
	"context"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestRedisFenceGCRaftAndPebbleWALDiskUsage(t *testing.T) {
	control := runRedisFenceGCRaftDiskTrial(t, false)
	cleaned := runRedisFenceGCRaftDiskTrial(t, true)
	t.Logf("physical allocated bytes (control): %+v; with online GC: %+v", control, cleaned)
	require.Less(t, cleaned.PebbleSST, control.PebbleSST)
	require.Positive(t, control.RaftWAL)
	require.Positive(t, cleaned.RaftWAL)
}

type redisFenceGCRaftDiskBytes struct {
	PebbleSST   int64
	PebbleWAL   int64
	PebbleTotal int64
	RaftWAL     int64
	RaftTotal   int64
	Combined    int64
}

func runRedisFenceGCRaftDiskTrial(t *testing.T, gc bool) redisFenceGCRaftDiskBytes {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	storeDir := filepath.Join(dir, "pebble")
	raftDir := filepath.Join(dir, "raft")
	st, err := store.NewPebbleStore(storeDir)
	require.NoError(t, err)
	_, err = distribution.NewCatalogStore(st).Save(ctx, 0, []distribution.RouteDescriptor{{RouteID: 1, GroupID: 1}})
	require.NoError(t, err)
	opened, err := newSingleRaftFactory().Create(raftengine.FactoryConfig{
		GroupID: 1, LocalID: "gc-disk", LocalAddress: "gc-disk", Bootstrap: true,
		StateMachine: NewKvFSMWithHLC(st, nil, WithRouteHistory(nil, 1)), DataDir: raftDir,
	})
	require.NoError(t, err)
	node := &redisFenceGCTestNode{group: &ShardGroup{Engine: opened.Engine, Store: st}}
	waitRedisFenceGCLeader(t, []*redisFenceGCTestNode{node}, "")
	workerStore := requireRedisFenceGCWorkerStore(t, node)
	if gc {
		require.NoError(t, stepRedisFenceGCLeader(ctx, node.group, workerStore, 0))
	}
	start := st.LastCommitTS()
	commit := start + 2
	keys := seedRedisFenceGCDiskTrial(t, ctx, node, start, commit)
	require.NoError(t, st.Compact(ctx, commit))
	if gc {
		sweepRedisFenceGCDiskTrial(t, ctx, node, workerStore, len(keys))
	}
	require.NoError(t, opened.Engine.Close())
	if opened.Close != nil {
		require.NoError(t, opened.Close())
	}
	require.NoError(t, st.Close())

	// Use the same flush and manual Pebble table compaction in both trials.
	// Opening Pebble here also gives both sides the same WAL reopen policy.
	comparer, err := store.OfflineMVCCComparer(storeDir)
	require.NoError(t, err)
	raw, err := pebble.Open(storeDir, &pebble.Options{Comparer: comparer, FormatMajorVersion: pebble.FormatVirtualSSTables})
	require.NoError(t, err)
	require.NoError(t, raw.Flush())
	require.NoError(t, raw.Compact(ctx, []byte{0}, []byte{0xff}, false))
	require.NoError(t, raw.Close())
	return measureRedisFenceGCRaftDiskTrial(t, dir, storeDir, raftDir)
}

func seedRedisFenceGCDiskTrial(t *testing.T, ctx context.Context, node *redisFenceGCTestNode, start, commit uint64) [][]byte {
	t.Helper()
	const count = 2048
	keys := make([][]byte, count)
	mutations := make([]*pb.Mutation, count)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "!redis|txn-wide-list|%08x/%08x/%08x", uint32(i), uint32(i)*2654435761, uint32(i)*2246822519)
		mutations[i] = &pb.Mutation{Op: pb.Op_PUT, Key: keys[i], Value: []byte(store.RedisFenceValue)}
	}
	require.NoError(t, redisFenceGCTestWrite(t, ctx, node, start, commit, nil, mutations))
	return keys
}

func sweepRedisFenceGCDiskTrial(t *testing.T, ctx context.Context, node *redisFenceGCTestNode, st redisFenceGCWorkerStore, count int) {
	t.Helper()
	var physicalCursor []byte
	for range count {
		require.NoError(t, runRedisFenceGCStep(ctx, node.group, &physicalCursor, 0))
		progress, err := st.RedisFenceGCProgress(ctx)
		require.NoError(t, err)
		if progress.Retired == uint64(count) && len(physicalCursor) == 0 {
			return
		}
	}
	t.Fatal("logical or physical Redis fence GC did not complete")
}

func measureRedisFenceGCRaftDiskTrial(t *testing.T, dir, storeDir, raftDir string) redisFenceGCRaftDiskBytes {
	t.Helper()
	var out redisFenceGCRaftDiskBytes
	require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		require.True(t, ok)
		size := stat.Blocks * 512
		out.Combined += size
		switch {
		case strings.HasPrefix(path, storeDir+string(filepath.Separator)):
			out.PebbleTotal += size
			if strings.HasSuffix(path, ".sst") {
				out.PebbleSST += size
			} else if strings.HasSuffix(path, ".log") {
				out.PebbleWAL += size
			}
		case strings.HasPrefix(path, raftDir+string(filepath.Separator)):
			out.RaftTotal += size
			if strings.HasSuffix(path, ".wal") {
				out.RaftWAL += size
			}
		}
		return nil
	}))
	return out
}
