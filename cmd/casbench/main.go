// casbench builds and drives isolated, explicitly instrumented CAS experiments.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/cockroachdb/errors"
)

func main() {
	if err := execute(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func execute(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: casbench overlay --root PATH --output PATH")
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	if args[0] == "put" {
		return putCommand(fs, args[1:])
	}
	if args[0] == "campaign" {
		return campaignCommand(fs, args[1:])
	}
	return utilityCommand(fs, args)
}

func utilityCommand(fs *flag.FlagSet, args []string) error {
	switch args[0] {
	case "overlay":
		root := fs.String("root", ".", "repository root")
		output := fs.String("output", "", "new private output directory")
		if err := fs.Parse(args[1:]); err != nil {
			return errors.WithStack(err)
		}
		return makeOverlay(*root, *output)
	case "pki":
		addresses := fs.String("addresses", "", "comma-separated voter addresses")
		output := fs.String("output", "", "new private artifact directory")
		remote := fs.String("remote-root", "", "absolute artifact directory on each VM")
		if err := fs.Parse(args[1:]); err != nil {
			return errors.WithStack(err)
		}
		return preparePKI(*addresses, *output, *remote)
	case "probe":
		addresses := fs.String("addresses", "", "comma-separated voter addresses")
		tlsDir := fs.String("tls-dir", "", "directory containing ca.pem, node.crt and node.key")
		plain := fs.Bool("plaintext", false, "explicit legacy preparation mode")
		if err := fs.Parse(args[1:]); err != nil {
			return errors.WithStack(err)
		}
		return probeCluster(*addresses, *tlsDir, *plain, os.Stdout)
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}
