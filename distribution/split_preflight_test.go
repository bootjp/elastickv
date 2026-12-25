package distribution

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTransferPreflightCannotTrustIncompleteVersionedEvidence(t *testing.T) {
	t.Parallel()
	job := SplitJob{SplitKey: []byte("m")}
	plan, err := PlanSplitPreflight(job.SplitKey, []byte("z"))
	require.NoError(t, err)
	_, err = plan.Initialize(job, 100, 100)
	require.Error(t, err)
	job, err = plan.Initialize(job, 100, 99)
	require.NoError(t, err)
	_, err = plan.Resume(job)
	require.NoError(t, err)
	for name, change := range map[string]func(*SplitJob){
		"missing":      func(j *SplitJob) { j.TransferPreflightProgress = j.TransferPreflightProgress[1:] },
		"unknown":      func(j *SplitJob) { j.TransferPreflightVersion++ },
		"unproven":     func(j *SplitJob) { j.TransferPreflightDone = true },
		"wrong split":  func(j *SplitJob) { j.SplitKey = []byte("n") },
		"wrong family": func(j *SplitJob) { j.TransferPreflightProgress[0].Family++ },
	} {
		t.Run(name, func(t *testing.T) {
			invalid := CloneSplitJob(job)
			change(&invalid)
			_, err := plan.Resume(invalid)
			require.Error(t, err)
		})
	}
}

func TestSplitPreflightProgressIsTentativeUntilPersisted(t *testing.T) {
	t.Parallel()
	job := SplitJob{JobID: 7, SplitKey: []byte("m"), Phase: SplitJobPhaseFence}
	plan, err := PlanSplitPreflight(job.SplitKey, []byte("z"))
	require.NoError(t, err)
	job, err = plan.Initialize(job, 10, 9)
	require.NoError(t, err)
	scan, err := plan.Resume(job)
	require.NoError(t, err)
	page, ok := scan.Next()
	require.True(t, ok)
	require.Equal(t, uint64(10), page.MaxCommitTS)
	require.Equal(t, job.SplitKey, page.RouteStart)
	require.Equal(t, []byte("z"), page.RouteEnd)
	require.False(t, scan.Restart())
	require.Error(t, scan.Accept(nil, false, 1))
	cursor := []byte("one")
	require.NoError(t, scan.Accept(cursor, false, 3))
	cursor[0] = 'X'
	require.Error(t, scan.Accept([]byte("one"), false, 1))
	saved := scan.Checkpoint()
	require.True(t, saved.PreflightAdvanced(job))
	require.True(t, scan.Restart())
	require.Empty(t, job.TransferPreflightProgress[0].Cursor)
	require.Equal(t, []byte("one"), saved.TransferPreflightProgress[0].Cursor)
	require.Equal(t, uint64(3), scan.Checkpoint().TransferPreflightProgress[0].AcceptedRows)
	for range job.TransferPreflightProgress {
		_, ok = scan.Next()
		require.True(t, ok)
		require.NoError(t, scan.Accept(nil, true, 0))
	}
	require.False(t, scan.Done())
	_, ok = scan.Next()
	require.False(t, ok)
	require.True(t, scan.Done())
	require.False(t, job.TransferPreflightDone)
	resumed, err := plan.Resume(scan.Checkpoint())
	require.NoError(t, err)
	require.True(t, resumed.Done())
}
