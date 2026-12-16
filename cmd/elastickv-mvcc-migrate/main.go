// Command elastickv-mvcc-migrate converts a stopped Raft group's plaintext
// Pebble FSM from the legacy MVCC key format to MemComparable keys.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

func run(ctx context.Context, groupDir string) (err error) {
	if groupDir == "" {
		return errors.New("-group-dir is required")
	}
	groupDir, err = filepath.Abs(groupDir)
	if err != nil {
		return errors.WithStack(err)
	}
	owner, err := etcd.AcquireOfflineBaselineOwnership(groupDir)
	if err != nil {
		return errors.Wrap(err, "acquire stopped Raft group ownership")
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	commit, digest, err := etcd.ReadOfflineMVCCMigrationCut(ctx, groupDir, owner)
	if err != nil {
		return errors.Wrap(err, "verify local Raft WAL and snapshot")
	}
	result, err := store.MigratePebbleStoreOffline(ctx, filepath.Join(groupDir, "fsm.db"), store.MemComparableMigrationCut{
		AppliedIndex: commit,
		RaftDigest:   digest,
	})
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(json.NewEncoder(os.Stdout).Encode(result))
}

func main() {
	groupDir := flag.String("group-dir", "", "stopped local Raft group directory containing fsm.db, snap, and wal")
	flag.Parse()
	if err := run(context.Background(), *groupDir); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
