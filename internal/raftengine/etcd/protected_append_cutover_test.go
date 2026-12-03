package etcd

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
)

func TestProtectedAppendBatchCutoverChangeBetweenMessages(t *testing.T) {
	e, _, client := appendBatchFixture(t)
	cutover := uint64(100)
	e.raftCutoverIndex = func() uint64 { return cutover }
	e.nativeAdmission = &recordingAdmission{check: func(context.Context, raftengine.NativeRequest) error {
		cutover = 99 // Both bounds cover every queued index.
		return nil
	}}
	for index := uint64(2); index <= 5; index++ {
		enqueueBatchAppend(t, client, index, nil)
	}
	handleFreshAppend(t, e)
	require.Len(t, e.protectedStepCh, 3)
	require.Nil(t, e.pendingProtectedStep)
	require.Len(t, e.rawNode.Ready().Entries, 1)
}

func TestProtectedAppendBatchCutoverChangeAfterSuffixRead(t *testing.T) {
	e, _, client := appendBatchFixture(t)
	enqueueBatchAppend(t, client, 2, nil)
	handleFreshAppend(t, e)
	require.NoError(t, e.drainReady())
	cutover := uint64(100)
	e.raftCutoverIndex = func() uint64 { return cutover }
	enqueueBatchAppend(t, client, 3, nil)
	enqueueBatchAppend(t, client, 4, nil)
	first := <-e.protectedStepCh
	cursor, classifier, ok := e.beginProtectedAppendBatch(first, nil)
	require.True(t, ok)
	cutover = 101
	_, ok = e.extendProtectedAppendBatch(cursor, <-e.protectedStepCh, classifier)
	require.False(t, ok)
	cursor.index = 2 // The persisted prefix ends at 2.
	require.False(t, e.protectedAppendPrefixIsData(cursor, classifier))
}
