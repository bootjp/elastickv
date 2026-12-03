package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type progressReadObservation struct {
	ts    uint64
	value string
	err   error
}

func TestRejectedRaftEntryProgressDoesNotBlockCommittedReads(t *testing.T) {
	for _, tc := range []struct {
		name      string
		read      func(*pebbleStore) progressReadObservation
		wantValue string
	}{
		{name: "watermark", read: func(s *pebbleStore) progressReadObservation {
			return progressReadObservation{ts: s.LastCommitTS()}
		}},
		{name: "versioned", wantValue: "value", read: func(s *pebbleStore) progressReadObservation {
			value, err := s.GetVersionAt(t.Context(), []byte("key"), 10)
			return progressReadObservation{ts: value.TS, value: string(value.Value), err: err}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, fs, release := newRaftDataWALSyncStore(t)
			require.NoError(t, s.ApplyMutationsRaftAt(t.Context(), raftEntryPut("key", "value"), nil, 10, 10, 1))
			fs.armed.Store(true)
			applied := make(chan error, 1)
			go func() {
				applied <- s.ApplyRaftEntry(t.Context(), 2, func(ctx context.Context) error {
					_, err := StageRaftEntryProgress(ctx, 2)
					return err
				})
			}()
			select {
			case <-fs.entered:
			case err := <-applied:
				t.Fatalf("progress returned before WAL sync: %v", err)
			case <-time.After(time.Second):
				t.Fatal("progress never reached WAL sync")
			}
			select {
			case err := <-applied:
				t.Fatalf("progress acknowledged before WAL sync: %v", err)
			default:
			}
			read := make(chan progressReadObservation, 1)
			go func() { read <- tc.read(s) }()
			var observed progressReadObservation
			blocked := false
			select {
			case observed = <-read:
			case <-time.After(100 * time.Millisecond):
				blocked = true
				t.Error("rejected entry progress blocked committed read behind WAL sync")
			}
			release()
			require.NoError(t, <-applied)
			if blocked {
				observed = <-read
			}
			require.NoError(t, observed.err)
			require.Equal(t, uint64(10), observed.ts)
			require.Equal(t, tc.wantValue, observed.value)
			index, present := raftEntryAppliedIndex(t, s)
			require.True(t, present)
			require.Equal(t, uint64(2), index)
			require.Equal(t, uint64(10), s.LastCommitTS())
		})
	}
}
