package etcd

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestWALRecoveryFrameBoundaries(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"damaged-padding", "tag-nine-eof", "invalid-tag-at-eof", "invalid-padding-at-eof"} {
		t.Run(mode, func(t *testing.T) {
			cfg, segment, data := damagedWALFrameFixture(t, mode)
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(cfg)
				if mode == "tag-nine-eof" {
					require.NoError(t, err)
					require.EqualValues(t, 10, p.CommitIndex())
					require.EqualValues(t, 10, p.SnapshotIndex())
					require.Empty(t, p.selected.entries)
					require.NoError(t, p.Close())
					backup, err := os.ReadFile(segment + ".broken")
					require.NoError(t, err)
					require.Equal(t, data, backup)
					continue
				}
				if p != nil {
					require.NoError(t, p.Close())
				}
				require.ErrorIs(t, err, ErrOfflineBaseline)
				unchanged, err := os.ReadFile(segment)
				require.NoError(t, err)
				require.True(t, bytes.Equal(data, unchanged))
				require.NoFileExists(t, segment+".broken")
			}
		})
	}
}

func damagedWALFrameFixture(t *testing.T, mode string) (OpenConfig, string, []byte) {
	t.Helper()
	f := newReceivedCutFixture(t)
	require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
	require.NoError(t, f.e.persist.Save(f.state, nil))
	segment := lastWALFile(t, filepath.Join(f.cfg.DataDir, walDirName))
	cut, err := os.ReadFile(segment)
	require.NoError(t, err)
	offset := 0
	for binary.LittleEndian.Uint64(cut[offset:]) != 0 {
		n := int(binary.LittleEndian.Uint64(cut[offset:]) & maxWALFrameSize)
		offset += 8 + ((n + 7) &^ 7)
	}
	entry := nativeReceivedEntries(11, 11, 2)
	entry[0].Data = []byte("entry-11")
	var hs *raftpb.HardState
	if mode == "damaged-padding" {
		hs = &raftpb.HardState{Term: proto.Uint64(2), Commit: proto.Uint64(11)}
	}
	require.NoError(t, f.e.persist.Save(hs, entry))
	f.stop(t)
	data, err := os.ReadFile(segment)
	require.NoError(t, err)
	// The entry body is word aligned, with a five-byte CRC varint.
	require.EqualValues(t, 24, binary.LittleEndian.Uint64(data[offset:]))
	require.EqualValues(t, 0x1a, data[offset+8+8])
	if mode == "damaged-padding" {
		img, err := readRuntimeNamespaceWAL(filepath.Dir(segment))
		require.NoError(t, err)
		require.EqualValues(t, 11, img.hardState.GetCommit())
		data[offset+7] = 0x87
	} else {
		data = data[:offset+8+9]
		switch mode {
		case "invalid-tag-at-eof":
			data[len(data)-1] = 0xff
		case "invalid-padding-at-eof":
			data[offset+7] = 0x87
		}
	}
	require.NoError(t, os.WriteFile(segment, data, 0600))
	return f.cfg, segment, data
}

func TestRollbackAllocatorOnlyStage(t *testing.T) {
	smallReceivedWAL(t)
	for _, mode := range []string{"owned", "unmarked", "foreign-marker"} {
		t.Run(mode, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			r, _ := f.stage(t)
			require.NoError(t, f.e.persist.SaveSnap(f.snapshot))
			f.stop(t)
			stage := r.rollbackStage(f.cfg.DataDir)
			require.NoError(t, os.Mkdir(stage, 0700))
			temp := filepath.Join(stage, "0.tmp")
			require.NoError(t, os.WriteFile(temp, []byte("allocator"), 0600))
			switch mode {
			case "owned":
				require.NoError(t, os.Link(filepath.Join(f.cfg.DataDir, receivedPendingName), stage+".building"))
			case "foreign-marker":
				require.NoError(t, os.WriteFile(stage+".building", []byte("foreign"), 0600))
			}
			for range 2 {
				p, err := PrepareReceivedSnapshotOpen(f.cfg)
				if mode == "owned" {
					require.NoError(t, err)
					require.Equal(t, r.Before.Index, p.SnapshotIndex())
					require.NoError(t, p.Close())
					require.NoFileExists(t, stage+".building")
					continue
				}
				require.Error(t, err)
				require.Nil(t, p)
				data, err := os.ReadFile(temp)
				require.NoError(t, err)
				require.Equal(t, "allocator", string(data))
			}
		})
	}
}
