package server

import (
	"flag"
	"io"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/cockroachdb/errors"
)

// SetBuildVersion records the build version the admin surfaces report. The
// root binary calls it before Run with its link-time main.adminBuildVersion.
func SetBuildVersion(v string) { adminBuildVersion = v }

// MemoryPressureExit reports whether memwatch triggered the shutdown, so the
// root binary can exit with its memory-pressure code.
func MemoryPressureExit() bool { return memoryPressureExit.Load() }

// RecordExplicitFlags notes which flags the operator set explicitly on fs
// after it is parsed. Storage-only mode suppresses only implicit addresses.
func (f *Flags) RecordExplicitFlags(fs *flag.FlagSet) {
	f.keyViz.RecordExplicit(fs)
	if !f.listeners.storageOnly {
		return
	}
	var redis, dynamo string
	fs.Visit(func(opt *flag.Flag) {
		switch opt.Name {
		case redisAddressFlag:
			redis = f.listeners.redisAddress
		case dynamoAddressFlag:
			dynamo = f.listeners.dynamoAddress
		}
	})
	f.listeners.redisAddress, f.listeners.dynamoAddress = redis, dynamo
}

// DispatchBootstrapOperator handles bootstrap and offline WAL commands
// before normal server startup.
func DispatchBootstrapOperator(args []string, w io.Writer) (bool, error) {
	if len(args) > 0 && args[0] == "wal-journal" {
		return true, dispatchWALJournalOperator(args[1:], w)
	}
	handled, err := clusterbootstrap.DispatchBootstrapOperator(args, w)
	return handled, errors.WithStack(err)
}
