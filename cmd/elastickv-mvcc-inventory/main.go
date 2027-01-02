// Command elastickv-mvcc-inventory reports the local evidence in a stopped
// copy of one data group. It never starts a server or installs a snapshot.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
)

const usageError = 2

func main() { os.Exit(run(context.Background(), os.Args[1:], os.Stdout)) }

func run(ctx context.Context, args []string, out io.Writer) int {
	flags := flag.NewFlagSet("elastickv-mvcc-inventory", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var dir string
	flags.Func("raft-data-dir", "stopped copy of a data group", func(path string) error {
		if dir != "" || path == "" {
			return errors.New("specify exactly one nonempty directory")
		}
		dir = path
		return nil
	})
	if err := flags.Parse(args); err != nil || dir == "" || flags.NArg() != 0 {
		_, _ = fmt.Fprintln(out, "Usage: elastickv-mvcc-inventory --raft-data-dir /offline/copy/group-1")
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return usageError
	}
	report := clusterbootstrap.InspectStoppedMVCC(ctx, dir)
	if err := json.NewEncoder(out).Encode(report); err != nil || len(report.Blockers) > 0 {
		return 1
	}
	return 0
}
