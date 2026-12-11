// Command elastickv-legacy-fence-gc retires captured legacy Redis OCC fences.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const defaultRate = 16
const maxRate = 1024

type options struct {
	addresses, token, ca, serverName         string
	candidates, manifest, checkpoint         string
	capture, captureSnapshot, writerEvidence string
	plan, planSHA                            string
	legacyPrefix, protectedPrefix            string
	group, limit, maxBatches                 uint64
	rate                                     int
	apply, plaintext                         bool
}

func main() {
	os.Exit(runCLI())
}

func runCLI() int {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return 0
	}
	fmt.Fprintf(os.Stderr, "elastickv-legacy-fence-gc: %v\n", err)
	return 1
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) > 0 && args[0] == "txn-cleanup" {
		return runTxnCleanup(ctx, args[1:], stdout, stderr)
	}
	opts, err := parseFlags(args, stderr)
	if err != nil {
		return err
	}
	input, err := loadInputs(opts)
	if err != nil {
		return err
	}
	client, err := openClients(opts)
	if err != nil {
		return err
	}
	defer client.close()
	var result summary
	if opts.apply {
		result, err = applyPlan(ctx, client, opts, input)
	} else {
		result, err = dryRun(ctx, client, opts, input)
	}
	if err != nil {
		return err
	}
	return errors.WithStack(json.NewEncoder(stdout).Encode(result))
}

func parseFlags(args []string, out io.Writer) (options, error) {
	var opts options
	fs := flag.NewFlagSet("elastickv-legacy-fence-gc", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.StringVar(&opts.addresses, "endpoints", "", "Comma-separated admin host:port addresses for this Raft group")
	fs.StringVar(&opts.token, "admin-token-file", "", "File containing the admin bearer token")
	fs.StringVar(&opts.ca, "tls-ca", "", "PEM file with additional TLS roots")
	fs.StringVar(&opts.serverName, "tls-server-name", "", "TLS certificate name override")
	fs.BoolVar(&opts.plaintext, "plaintext-loopback", false, "Use plaintext only to literal loopback addresses")
	fs.StringVar(&opts.candidates, "candidates", "", "Existing gzip file with one hex key per line")
	fs.StringVar(&opts.manifest, "manifest", "", "Existing dry-run.json recording capture snapshot and candidate SHA-256")
	fs.StringVar(&opts.checkpoint, "checkpoint", "", "Existing checkpoint.json from this candidate list")
	fs.StringVar(&opts.capture, "capture-db", "", "Read-only local copy of the capture-time fsm.db")
	fs.StringVar(&opts.captureSnapshot, "capture-snapshot", "", "Source snapshot name of --capture-db")
	fs.StringVar(&opts.writerEvidence, "writer-evidence", "", "Reviewed record establishing Redis ownership of the legacy namespace at capture")
	fs.StringVar(&opts.plan, "plan", "", "New dry-run output plan, or existing reviewed plan with --apply")
	fs.StringVar(&opts.planSHA, "plan-sha256", "", "Reviewed plan SHA-256 from the dry run")
	fs.Uint64Var(&opts.group, "group", 0, "Single Raft data-group ID")
	fs.Uint64Var(&opts.limit, "limit", 0, "Maximum input rows to examine in this dry run (0 means all remaining)")
	fs.Uint64Var(&opts.maxBatches, "max-batches", 0, "Maximum plan batches to apply in this invocation (0 means all remaining)")
	fs.IntVar(&opts.rate, "rate", defaultRate, "Candidate rate per second, including retained rows in dry run")
	fs.BoolVar(&opts.apply, "apply", false, "Explicitly apply a previously reviewed plan")
	if err := fs.Parse(args); err != nil {
		return opts, errors.WithStack(err)
	}
	if fs.NArg() != 0 {
		return opts, errors.New("unexpected positional arguments")
	}
	return opts, opts.validate()
}

func (o options) validate() error {
	for _, required := range []string{o.addresses, o.token, o.candidates, o.checkpoint, o.manifest} {
		if required == "" {
			return errors.New("endpoints, admin token file, candidates, manifest and checkpoint are required")
		}
	}
	if o.group == 0 || o.rate < 1 || o.rate > maxRate {
		return errors.New("group and a candidate rate within bounds are required")
	}
	if o.apply {
		return o.validateApply()
	}
	if o.maxBatches != 0 || o.planSHA != "" || (o.capture == "") != (o.captureSnapshot == "") {
		return errors.New("supply both capture DB and snapshot name; --max-batches and --plan-sha256 are apply options")
	}
	return nil
}

func (o options) validateApply() error {
	if o.plan == "" || o.planSHA == "" || o.limit != 0 || o.capture != "" || o.captureSnapshot != "" {
		return errors.New("--apply requires a reviewed plan and digest; capture and --limit are dry-run options")
	}
	return nil
}

type summary struct {
	Mode            string `json:"mode"`
	CandidateSHA256 string `json:"candidate_sha256"`
	CheckpointSHA   string `json:"checkpoint_sha256"`
	Checkpoint      uint64 `json:"checkpoint_cursor"`
	Remaining       uint64 `json:"remaining_input"`
	PlanSHA         string `json:"plan_sha256,omitempty"`
	CaptureIndex    uint64 `json:"capture_applied_index,omitempty"`
	CaptureThrough  uint64 `json:"capture_through,omitempty"`
	Examined        uint64 `json:"examined"`
	Eligible        uint64 `json:"eligible"`
	Protected       uint64 `json:"protected"`
	Updated         uint64 `json:"updated"`
	Absent          uint64 `json:"absent"`
	Unknown         uint64 `json:"unknown"`
	Acknowledged    uint64 `json:"acknowledged"`
	Retired         uint64 `json:"retired"`
	SkippedAtApply  uint64 `json:"skipped_at_apply"`
}

func (s *summary) observe(verdict store.LegacyRedisFenceVerdict) {
	s.Examined++
	switch verdict {
	case store.LegacyRedisFenceUnknown:
		s.Unknown++
	case store.LegacyRedisFenceEligible:
		s.Eligible++
	case store.LegacyRedisFenceProtected:
		s.Protected++
	case store.LegacyRedisFenceUpdated:
		s.Updated++
	case store.LegacyRedisFenceAbsent:
		s.Absent++
	default:
		s.Unknown++
	}
}
