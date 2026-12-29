package filesystem

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/fskeys"
	"github.com/bootjp/elastickv/kv"
	"github.com/stretchr/testify/require"
)

func TestUnlinkDirectoryCommitsOneOrderedMutation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var samples int64
	svc := newTestServiceWithOptions(t, []uint64{2}, WithClock(func() time.Time {
		samples++
		return time.Unix(0, samples)
	}))
	require.NoError(t, svc.InitializeRoot(ctx, testRootMode, 1000, 1000))
	name := []byte("child")
	dir, err := svc.Mkdir(ctx, RootInode, name, CreateOptions{Mode: testDirMode})
	require.NoError(t, err)
	rec := attachRecorder(svc)
	before := samples
	intent := fskeys.IntentKey([]byte("remove"))
	require.NoError(t, svc.unlink(ctx, RootInode, name, true, intent))
	require.Equal(t, before+1, samples)
	intent[0] ^= 1
	require.Len(t, rec.requests, 1)
	req := rec.requests[0]
	dirKey := fskeys.DirEntryKey(RootInode, name)
	usageKey := usageRouteKeyFromKey(dirKey)
	wantIntent := fskeys.IntentKey([]byte("remove"))
	require.True(t, req.IsTxn)
	require.Equal(t, [][]byte{
		fskeys.InodeKey(RootInode), dirKey, fskeys.InodeKey(dir.Inode), fskeys.HomeKey(dir.Inode),
		fskeys.DirVersionKey(dir.Inode), usageKey, wantIntent,
	}, req.ReadKeys)
	wantKeys := [][]byte{
		dirKey, fskeys.InodeKey(dir.Inode), fskeys.HomeKey(dir.Inode), fskeys.DirVersionKey(dir.Inode),
		fskeys.InodeKey(RootInode), fskeys.DirVersionKey(RootInode), usageKey, wantIntent,
	}
	wantOps := []kv.OP{kv.Del, kv.Del, kv.Del, kv.Del, kv.Put, kv.Put, kv.Put, kv.Del}
	require.Len(t, req.Elems, len(wantKeys))
	for i, elem := range req.Elems {
		require.Equal(t, wantKeys[i], elem.Key)
		require.Equal(t, wantOps[i], elem.Op)
	}
	root, err := svc.GetAttr(ctx, RootInode)
	require.NoError(t, err)
	require.EqualValues(t, directoryInitialNlink, root.Nlink)
	require.Equal(t, before+1, root.CtimeNsec)
	require.Equal(t, root.CtimeNsec, root.MtimeNsec)
}

func TestUnlinkFailedDispatchKeepsLargeFile(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	svc := newTestService(t, 2)
	require.NoError(t, svc.InitializeRoot(ctx, testRootMode, 1000, 1000))
	name := []byte("retained")
	file, err := svc.Create(ctx, RootInode, name, CreateOptions{Mode: testFileMode})
	require.NoError(t, err)
	payload := bytes.Repeat([]byte("abcd"), chunkDeleteTxnPageSize+1)
	_, err = svc.Write(ctx, file.Inode, 0, 0, payload)
	require.NoError(t, err)
	fail := &failNthDispatchCoordinator{inner: &testCoordinator{st: svc.store}, failAt: 1, err: context.Canceled}
	svc.dispatch = fail
	require.ErrorIs(t, svc.unlink(ctx, RootInode, name, false, nil), context.Canceled)
	require.Equal(t, 1, fail.calls)
	_, err = svc.Resolve(ctx, RootInode, name)
	require.NoError(t, err)
	got, err := svc.Read(ctx, file.Inode, 0, 0, uint64(len(payload)))
	require.NoError(t, err)
	require.Equal(t, payload, got)
}

func TestUnlinkPreservesAnotherLink(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	svc := newTestService(t, 2)
	require.NoError(t, svc.InitializeRoot(ctx, testRootMode, 1000, 1000))
	file, err := svc.Create(ctx, RootInode, []byte("first"), CreateOptions{Mode: testFileMode})
	require.NoError(t, err)
	ts := svc.store.LastCommitTS()
	meta, err := svc.inodeAt(ctx, file.Inode, ts)
	require.NoError(t, err)
	meta.Nlink++
	inode, err := putElem(fskeys.InodeKey(file.Inode), meta)
	require.NoError(t, err)
	alias, err := putElem(fskeys.DirEntryKey(RootInode, []byte("second")), DirEntry{Inode: file.Inode, Type: meta.Type})
	require.NoError(t, err)
	require.NoError(t, svc.dispatchTxn(ctx, ts, []*kv.Elem[kv.OP]{inode, alias}, [][]byte{inode.Key, alias.Key}))

	rec := attachRecorder(svc)
	require.NoError(t, svc.unlink(ctx, RootInode, []byte("first"), false, nil))
	require.Len(t, rec.requests, 1)
	require.True(t, keyInSet(rec.requests[0].ReadKeys, fskeys.HomeKey(file.Inode)))
	require.False(t, keyInSet(rec.requests[0].ReadKeys, usageRouteKeyFromKey(alias.Key)))
	remaining, err := svc.Resolve(ctx, RootInode, []byte("second"))
	require.NoError(t, err)
	require.Equal(t, file.Inode, remaining)
	stat, err := svc.GetAttr(ctx, remaining)
	require.NoError(t, err)
	require.EqualValues(t, fileInitialNlink, stat.Nlink)
}

func TestPlanUnlinkLeavesNamespaceUnchanged(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	svc := newTestService(t, 2)
	require.NoError(t, svc.InitializeRoot(ctx, testRootMode, 1000, 1000))
	name := []byte("child")
	dir, err := svc.Mkdir(ctx, RootInode, name, CreateOptions{Mode: testDirMode})
	require.NoError(t, err)
	rec := attachRecorder(svc)
	ts := svc.store.LastCommitTS()
	intent := fskeys.IntentKey([]byte("planned"))
	plan, err := svc.planUnlink(ctx, ts, RootInode, name, true, intent)
	require.NoError(t, err)
	require.Nil(t, plan.cleanup)
	require.NotEmpty(t, plan.readKeys)
	require.NotEmpty(t, plan.elems)
	readKey := plan.readKeys[len(plan.readKeys)-1]
	deleteKey := plan.elems[len(plan.elems)-1].Key
	intent[0] ^= 1
	require.Equal(t, fskeys.IntentKey([]byte("planned")), readKey)
	require.Equal(t, readKey, deleteKey)
	readKey[0] ^= 1
	require.Equal(t, fskeys.IntentKey([]byte("planned")), deleteKey)
	require.Empty(t, rec.requests)
	got, err := svc.Resolve(ctx, RootInode, name)
	require.NoError(t, err)
	require.Equal(t, dir.Inode, got)
	require.Equal(t, ts, svc.store.LastCommitTS())
}
