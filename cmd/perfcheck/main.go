// perfcheck drives isolated ElasticKV performance comparisons.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/bootjp/elastickv/internal/perfcheck"
)

const invalidUsage = 2

func runFlags(flags *flag.FlagSet, cfg *perfcheck.RunConfig) {
	flags.StringVar(&cfg.Profile, "profile", perfcheck.GRPC, "standalone, api, grpc, or wal")
	flags.StringVar(&cfg.BaseDir, "baseline", "baseline", "baseline source checkout")
	flags.StringVar(&cfg.HeadDir, "candidate", "candidate", "candidate source checkout")
	flags.StringVar(&cfg.Harness, "harness", ".", "trusted checkout containing the gRPC probe")
	flags.StringVar(&cfg.BaseSHA, "base-sha", "", "baseline commit")
	flags.StringVar(&cfg.HeadSHA, "candidate-sha", "", "candidate commit")
	flags.StringVar(&cfg.Output, "output", "", "new evidence directory (defaults to a temporary location)")
	flags.StringVar(&cfg.Scratch, "scratch", "", "new binary and scratch directory (defaults to a temporary location)")
	flags.IntVar(&cfg.Seconds, "seconds", 0, "override cluster phase duration")
}

func run(ctx context.Context, args []string) (int, error) {
	if len(args) == 0 {
		return invalidUsage, errors.New("usage: perfcheck run|measure|diagnose|verify-policy|reconcile-api-status [flags]")
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	switch args[0] {
	case "run":
		var cfg perfcheck.RunConfig
		runFlags(flags, &cfg)
		if err := flags.Parse(args[1:]); err != nil {
			return invalidUsage, fmt.Errorf("parse flags: %w", err)
		}
		return wrapOutcome(perfcheck.Run(ctx, cfg))
	case "measure":
		return measure(ctx, flags, args[1:])
	case "diagnose":
		var cfg perfcheck.DiagnosisConfig
		runFlags(flags, &cfg.RunConfig)
		flags.StringVar(&cfg.History, "history", ".", "checkout of main with first-parent history")
		flags.StringVar(&cfg.MainSHA, "main-sha", "", "main tip")
		flags.StringVar(&cfg.Repository, "repository", "", "GitHub owner/repository used for PR lookup")
		if err := flags.Parse(args[1:]); err != nil {
			return invalidUsage, fmt.Errorf("parse flags: %w", err)
		}
		return wrapOutcome(perfcheck.Diagnose(ctx, cfg))
	case "verify-policy":
		return apiPolicy(ctx, flags, args[1:], perfcheck.VerifyPolicy)
	case "reconcile-api-status":
		return apiPolicy(ctx, flags, args[1:], perfcheck.ReconcileAPIStatus)
	default:
		return invalidUsage, fmt.Errorf("unknown command %q", args[0])
	}
}

func apiPolicy(ctx context.Context, flags *flag.FlagSet, args []string, execute func(context.Context, perfcheck.PolicyConfig) error) (int, error) {
	var cfg perfcheck.PolicyConfig
	flags.StringVar(&cfg.Repository, "repository", "", "GitHub owner/repository")
	flags.StringVar(&cfg.BaseSHA, "policy-sha", "", "approved main revision defining the measurement policy")
	flags.Int64Var(&cfg.Run, "run-id", 0, "completed pull request Actions run")
	flags.IntVar(&cfg.Attempt, "attempt", 0, "completed Actions run attempt")
	if err := flags.Parse(args); err != nil {
		return invalidUsage, fmt.Errorf("parse flags: %w", err)
	}
	if err := execute(ctx, cfg); err != nil {
		return wrapOutcome(invalidUsage, err)
	}
	return 0, nil
}

func measure(ctx context.Context, flags *flag.FlagSet, args []string) (int, error) {
	var cfg perfcheck.MeasurementConfig
	flags.StringVar(&cfg.Profile, "profile", perfcheck.API, "standalone, api, or grpc")
	flags.StringVar(&cfg.BaseBinary, "baseline", "", "baseline server binary")
	flags.StringVar(&cfg.HeadBinary, "candidate", "", "candidate server binary")
	flags.StringVar(&cfg.Probe, "probe", "", "gRPC probe binary")
	flags.StringVar(&cfg.BaseSHA, "base-sha", "", "baseline commit")
	flags.StringVar(&cfg.HeadSHA, "candidate-sha", "", "candidate commit")
	flags.StringVar(&cfg.Output, "output", "results", "new evidence directory")
	flags.IntVar(&cfg.Seconds, "seconds", 0, "override cluster phase duration")
	flags.IntVar(&cfg.UID, "server-uid", 0, "run server children under this unprivileged UID")
	flags.BoolVar(&cfg.HealthyOnly, "healthy-only", false, "measure only the healthy cluster")
	if err := flags.Parse(args); err != nil {
		return invalidUsage, fmt.Errorf("parse flags: %w", err)
	}
	return wrapOutcome(perfcheck.Measure(ctx, cfg))
}

func wrapOutcome(exit int, err error) (int, error) {
	if err != nil {
		return exit, fmt.Errorf("performance check: %w", err)
	}
	return exit, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	exit, err := run(ctx, os.Args[1:])
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(exit)
}
