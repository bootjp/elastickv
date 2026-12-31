package server

import (
	"bufio"
	"context"
	"flag"
	"io"
	"os"
	"strconv"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/cockroachdb/errors"
)

const walV2VerifyEverySaveEnv = "ELASTICKV_WAL_V2_VERIFY_EVERY_SAVE"

func dispatchWALJournalOperator(args []string, output io.Writer) error {
	if len(args) == 0 || args[0] != "convert" {
		return errors.New("expected wal-journal convert")
	}
	return runWALJournalConversion(args[1:], output)
}

func runWALJournalConversion(args []string, output io.Writer) error {
	flags := flag.NewFlagSet("wal-journal convert", flag.ContinueOnError)
	flags.SetOutput(output)
	dir := flags.String("dir", "", "stopped native Raft group directory")
	provision := flags.String("provision", "", "independent MVCC recovery provision directory")
	group := flags.Uint64("group", 0, "Raft group ID")
	raftID := flags.String("raft-id", "", "configured local Raft ID")
	direction := flags.String("direction", "", "upgrade or rollback")
	unencrypted := flags.Bool("unencrypted", false, "confirm the stopped server configuration has encryption disabled and no encryption sidecar")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return errors.WithStack(err)
	}
	var conversion etcd.WALJournalConversion
	switch *direction {
	case "upgrade":
		conversion = etcd.WALJournalUpgrade
	case "rollback":
		conversion = etcd.WALJournalRollback
	default:
		return errors.New("WAL conversion requires --direction upgrade or rollback")
	}
	if *raftID == "" || !*unencrypted {
		return errors.New("WAL conversion requires --raft-id and explicit --unencrypted confirmation")
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected arguments after wal-journal convert")
	}
	return errors.WithStack(etcd.ConvertWALJournal(context.Background(), *dir, *provision, *group, raftengine.DeriveNodeID(*raftID), conversion, verifyPlainWALSnapshot))
}

func walV2VerifyEverySave() bool {
	return os.Getenv(walV2VerifyEverySaveEnv) == strconv.FormatBool(true)
}

func verifyPlainWALSnapshot(payload io.Reader) error {
	_, cutover, checkpoint, err := kv.ReadSnapshotHeaderWithCheckpoint(bufio.NewReader(payload))
	if err != nil {
		return errors.WithStack(err)
	}
	if cutover != 0 || checkpoint != (encryption.SnapshotCheckpoint{}) {
		return errors.New("WAL journal v2 does not support an encryption snapshot checkpoint")
	}
	return nil
}
