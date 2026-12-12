// Run this file as an etcd package test in b6607a179 with CLEANUP_FIXTURE_DIR
// set to an empty temporary directory. Each zip contains that leader's native
// WAL, peers and selected snapshot. The receiver opens a fresh FSM directory.
package etcd

import (
	"archive/zip"
	"bytes"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestGeneratePhysicalCleanup(t *testing.T) {
	out := os.Getenv("CLEANUP_FIXTURE_DIR")
	require.DirExists(t, out)
	useSmallMVCCStartupWAL(t)
	for _, cut := range []string{"before", "after", "encrypted-before"} {
		t.Run(cut, func(t *testing.T) {
			dir := t.TempDir()
			st, _, cfg := openSnapshotCrashStore(t, dir)
			cfg.Bootstrap = true
			if cut == "encrypted-before" {
				keys := encryption.NewKeystore()
				require.NoError(t, keys.Set(7, bytes.Repeat([]byte{7}, encryption.KeySize)))
				cipher, err := encryption.NewCipher(keys)
				require.NoError(t, err)
				cfg.RaftCipher, cfg.RaftCutoverIndex = cipher, func() uint64 { return 1 }
			}
			e, err := Open(t.Context(), cfg)
			require.NoError(t, err)
			_, err = e.AddLearner(t.Context(), "learner", "127.0.0.1:7002", 0)
			require.NoError(t, err)
			propose := func(raw []byte) (uint64, any) {
				if cfg.RaftCipher != nil {
					raw, err = encryption.WrapRaftPayload(cfg.RaftCipher, 7, newRaftNonce(t), raw)
					require.NoError(t, err)
				}
				r, err := e.Propose(t.Context(), raw)
				require.NoError(t, err)
				return r.CommitIndex, r.Response
			}
			snapshot := func(index uint64) {
				snap, err := cfg.StateMachine.Snapshot()
				require.NoError(t, err)
				var data bytes.Buffer
				_, err = snap.WriteTo(&data)
				require.NoError(t, err)
				require.NoError(t, snap.Close())
				peers, ok, err := LoadPersistedPeers(dir)
				require.NoError(t, err)
				require.True(t, ok)
				config := confStateForSnapshotRestorePeers(peers)
				require.Len(t, config.Learners, 1)
				e.snapshotMu.Lock()
				err = e.persistLocalSnapshotPayloadLocked(index, data.Bytes(), &config)
				e.snapshotMu.Unlock()
				require.NoError(t, err)
			}
			raw, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{{Ts: 10, Mutations: []*pb.Mutation{
				{Key: []byte("n"), Value: []byte("first")}, {Key: []byte("o"), Value: []byte("second")},
			}}}})
			require.NoError(t, err)
			index, _ := propose(raw)
			if cut != "after" {
				snapshot(index)
			}
			page, err := kv.MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{
				JobId: 7, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS, KeyFamily: 1,
				RangeStart: []byte("m"), RangeEnd: []byte("z"), MaxVersions: 1, MaxCommitTs: 10,
			})
			require.NoError(t, err)
			index, response := propose(page)
			require.EqualValues(t, 1, response.(store.CleanupVersionsResult).DeletedRows)
			if cut == "after" {
				snapshot(index)
			}
			require.NoError(t, e.Close())
			require.NoError(t, st.Close())
			file, err := os.Create(filepath.Join(out, cut+".zip"))
			require.NoError(t, err)
			z := zip.NewWriter(file)
			require.NoError(t, fs.WalkDir(os.DirFS(dir), ".", func(path string, d fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if d.IsDir() || strings.HasPrefix(path, "fsm.db") {
					return nil
				}
				w, err := z.Create(path)
				if err != nil {
					return err
				}
				f, err := os.Open(filepath.Join(dir, path))
				if err != nil {
					return err
				}
				defer f.Close()
				_, err = io.Copy(w, f)
				return err
			}))
			require.NoError(t, z.Close())
			require.NoError(t, file.Close())
		})
	}
}
