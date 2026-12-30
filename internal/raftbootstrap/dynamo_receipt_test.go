package raftbootstrap

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDynamoReceiptMarkerSurvivesProtectedPublication(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		from, want string
		m1b        bool
	}{
		{"etcd+ddi1\n", "etcd-bootstrap-v1+ddi1\n", false},
		{"etcd+m1b+ddi1\n", "etcd-bootstrap-v2-m1b+ddi1\n", true},
	} {
		t.Run(tc.from, func(t *testing.T) {
			dir := t.TempDir()
			files := NewStore(dir)
			in, e := fixture(t)
			put(t, dir, MarkerFile, []byte(tc.from))
			require.NoError(t, files.Publish(in, e))
			require.Equal(t, tc.want, string(diskBytes(t, dir, MarkerFile)))
			require.NoError(t, files.Publish(in, e))
			fenced, err := files.InspectRequiredMarkerFence(in.Identity)
			require.NoError(t, err)
			require.Equal(t, tc.m1b, fenced)
			_, err = files.UpgradeRequiredMarkerFence(in.Identity)
			require.NoError(t, err)
			require.Equal(t, "etcd-bootstrap-v2-m1b+ddi1\n", string(diskBytes(t, dir, MarkerFile)))
		})
	}
}

func TestDynamoReceiptFencePublicationBoundaries(t *testing.T) {
	t.Parallel()
	for _, step := range steps {
		t.Run(step, func(t *testing.T) {
			dir := t.TempDir()
			files := NewStore(dir)
			put(t, dir, MarkerFile, []byte(MarkerLegacyFenced))
			instrument(files, func(event string) error {
				if event == MarkerFile+":"+step {
					return errDisk
				}
				return nil
			}, func(string) {}, 0, "")
			require.ErrorIs(t, files.RequireDynamoReceipts(nil), errDisk)
			require.Contains(t, []string{MarkerLegacyFenced, "etcd+m1b+ddi1\n"}, string(diskBytes(t, dir, MarkerFile)))
			reopened := NewStore(dir)
			require.NoError(t, reopened.RequireDynamoReceipts(nil))
			required, err := DynamoReceiptFence(dir)
			require.NoError(t, err)
			require.True(t, required)
			require.Equal(t, "etcd+m1b+ddi1\n", string(diskBytes(t, dir, MarkerFile)))
		})
	}
}

func TestDynamoReceiptRequiredRestartPropagatesDirectorySyncFailure(t *testing.T) {
	dir := t.TempDir()
	put(t, dir, MarkerFile, []byte("etcd+m1b+ddi1\n"))
	reopened := NewStore(dir)
	instrument(reopened, func(event string) error {
		if event == ":dir-sync" {
			return errDisk
		}
		return nil
	}, func(string) {}, 0, "")
	require.ErrorIs(t, reopened.RequireDynamoReceipts(nil), errDisk)
	require.Equal(t, "etcd+m1b+ddi1\n", string(diskBytes(t, dir, MarkerFile)))
	require.NoError(t, NewStore(dir).RequireDynamoReceipts(nil))
}

func TestDynamoReceiptFenceRequiresCompletePair(t *testing.T) {
	t.Parallel()
	in, e := fixture(t)
	dir := t.TempDir()
	files := NewStore(dir)
	require.ErrorIs(t, files.RequireDynamoReceipts(nil), ErrInconsistent)
	put(t, dir, MarkerFile, []byte(MarkerV1))
	require.ErrorIs(t, files.RequireDynamoReceipts(&in), ErrInconsistent)
	require.ErrorIs(t, files.RequireDynamoReceipts(nil), ErrInconsistent)
	require.Equal(t, MarkerV1, string(diskBytes(t, dir, MarkerFile)))
	for _, raw := range []string{"etcd+ddi1+ddi1\n", "etcd+m1b+ddi1", "etcd+ddi2\n", "unknown+ddi1\n"} {
		put(t, dir, MarkerFile, []byte(raw))
		require.Error(t, files.RequireDynamoReceipts(nil))
		require.Equal(t, raw, string(diskBytes(t, dir, MarkerFile)))
	}
	put(t, dir, MarkerFile, []byte("etcd\n"))
	require.NoError(t, files.Publish(in, e))
	require.ErrorIs(t, files.RequireDynamoReceipts(nil), ErrInconsistent)
	other := in
	other.Identity.Group++
	require.Error(t, files.RequireDynamoReceipts(&other))
	require.NoError(t, files.RequireDynamoReceipts(&in))
	require.Equal(t, "etcd-bootstrap-v1+ddi1\n", string(diskBytes(t, dir, MarkerFile)))
	require.NoError(t, files.RequireDynamoReceipts(&in))
}

func TestDynamoReceiptFenceRetrySyncsRequiredMarker(t *testing.T) {
	t.Parallel()
	for _, step := range []string{"dir-open", "dir-sync", "dir-close"} {
		t.Run(step, func(t *testing.T) {
			dir := t.TempDir()
			files := NewStore(dir)
			put(t, dir, MarkerFile, []byte(MarkerLegacyFenced))
			instrument(files, func(event string) error {
				if event == MarkerFile+":dir-sync" {
					return errDisk
				}
				return nil
			}, func(string) {}, 0, "")
			require.ErrorIs(t, files.RequireDynamoReceipts(nil), errDisk)
			require.Equal(t, "etcd+m1b+ddi1\n", string(diskBytes(t, dir, MarkerFile)))

			for attempt := range 3 {
				reopened := NewStore(dir)
				var events []string
				instrument(reopened, func(event string) error {
					events = append(events, event)
					// No temporary file is created on this path, so the
					// instrumentation's current filename remains empty.
					if attempt < 2 && event == ":"+step {
						return errDisk
					}
					return nil
				}, func(string) {}, 0, "")
				err := reopened.RequireDynamoReceipts(nil)
				if attempt < 2 {
					require.ErrorIs(t, err, errDisk)
				} else {
					require.NoError(t, err)
				}
				want := []string{":dir-open", ":dir-sync", ":dir-close"}
				if attempt < 2 && step == "dir-open" {
					want = want[:1]
				}
				require.Equal(t, want, events)
				require.Equal(t, "etcd+m1b+ddi1\n", string(diskBytes(t, dir, MarkerFile)))
			}
		})
	}
}

func TestDynamoReceiptFencePreservesCopiedLegacyMarker(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, MarkerFile)
	for _, tc := range []struct {
		marker string
		mode   os.FileMode
		legacy bool
	}{
		{"etcd", 0o644, true},
		{" ETCD \n", 0o640, true},
		{"", 0o644, true},
		{MarkerLegacyFenced, 0o644, true},
		{MarkerV2, 0o644, false},
		{"etcd+m1b+ddi1\n", 0o644, false},
	} {
		require.NoError(t, os.WriteFile(path, []byte(tc.marker), 0o600))
		require.NoError(t, os.Chmod(path, tc.mode))
		required, err := DynamoReceiptFence(dir)
		require.False(t, required)
		if tc.legacy {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, ErrInvalid)
		}
	}
}

func TestDynamoReceiptEnrollsCopiedLegacyMarkers(t *testing.T) {
	for _, tc := range []struct {
		marker, canonical string
		mode              os.FileMode
	}{
		{MarkerLegacyFenced, "etcd+m1b+ddi1\n", 0o640},
		{" ETCD \n", "etcd+ddi1\n", 0o640},
		{" ETCD \n", "etcd+ddi1\n", 0o600},
		{"", "etcd+ddi1\n", 0o600},
	} {
		dir := t.TempDir()
		path := filepath.Join(dir, MarkerFile)
		require.NoError(t, os.WriteFile(path, []byte(tc.marker), 0o600))
		require.NoError(t, os.Chmod(path, tc.mode))
		require.NoError(t, NewStore(dir).RequireDynamoReceipts(nil))
		require.Equal(t, tc.canonical, string(diskBytes(t, dir, MarkerFile)))
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	}
}
