package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
)

const decisionDuration = 120 * time.Second
const decisionWarmup = 30 * time.Second
const decisionPairs = 10
const maximumRate = 65536
const namespacePrefixKey = "prefix"

type campaignConfig struct {
	Endpoint string        `json:"endpoint"`
	Voters   string        `json:"voters"`
	TLS      string        `json:"-"`
	Output   string        `json:"-"`
	Duration time.Duration `json:"duration_ns"`
	Warmup   time.Duration `json:"warmup_ns"`
	Pairs    int           `json:"pairs"`
	Rate     int           `json:"fixed_rate"`
	Cell     string        `json:"cell"`
}

type campaign struct {
	config      campaignConfig
	state       *loadState
	connections map[string]*grpc.ClientConn
	identity    map[string]nodeIdentity
	summaries   []trialSummary
	root        *os.Root
}

type nodeIdentity struct {
	Term   uint64 `json:"term,string"`
	Config uint64 `json:"config,string"`
	Leader string `json:"leader"`
}

func campaignCommand(fs *flag.FlagSet, args []string) error {
	var c campaignConfig
	fs.StringVar(&c.Endpoint, "endpoint", "", "fixed leader endpoint")
	fs.StringVar(&c.Voters, "voters", "", "three voter endpoints")
	fs.StringVar(&c.TLS, "tls-dir", "", "verified TLS directory")
	fs.StringVar(&c.Output, "output", "", "new output directory")
	fs.DurationVar(&c.Duration, "duration", decisionDuration, "measured and calibration duration")
	fs.DurationVar(&c.Warmup, "warmup", decisionWarmup, "warmup before each measured arm")
	fs.IntVar(&c.Pairs, "pairs", decisionPairs, "matched alternating pairs")
	fs.IntVar(&c.Rate, "rate", 0, "diagnostic fixed rate; zero calibrates")
	fs.StringVar(&c.Cell, "cell", cellPrimary, "primary or hot")
	if err := fs.Parse(args); err != nil {
		return errors.WithStack(err)
	}
	if err := c.validate(); err != nil {
		return err
	}
	return runCampaign(c)
}

func (c campaignConfig) validate() error {
	if c.Output == "" || c.Endpoint == "" || min(c.Warmup, c.Duration) < time.Second || c.Pairs < 1 || c.Pairs > decisionPairs || c.Rate < 0 || c.Rate > maximumRate {
		return fmt.Errorf("invalid bounded campaign parameters")
	}
	return validateTrial(trialSpec{Arm: armFresh, Cell: c.Cell, Rate: max(1, c.Rate), Duration: max(c.Duration, c.Warmup)})
}

func runCampaign(config campaignConfig) error {
	c, err := openCampaign(config)
	if err != nil {
		return err
	}
	defer c.close()
	ctx := context.Background()
	if err := c.initialize(ctx); err != nil {
		return err
	}
	rate := config.Rate
	if rate == 0 {
		control, err := c.calibrate(ctx)
		if err != nil {
			return err
		}
		rate = max(1, control*decisionOfferedPercent/percentageDenominator)
	}
	if err := c.writeJSON("frozen-rate.json", map[string]int{"rate": rate}); err != nil {
		return err
	}
	if err := c.prepareMeasurement(ctx); err != nil {
		return err
	}
	if err := c.pairs(ctx, rate); err != nil {
		return err
	}
	if err := c.verifyHeads(ctx); err != nil {
		return err
	}
	return c.writeJSON("result.json", c.report())
}

func (c *campaign) prepareMeasurement(ctx context.Context) error {
	state, err := seedState(ctx, c.connections[c.config.Endpoint], fmt.Sprintf("bench1535/measured-%d/", time.Now().UnixNano()), c.config.Cell)
	if err != nil {
		return err
	}
	c.state = state
	if err := c.writeJSON("measurement-initial.json", state.initial); err != nil {
		return err
	}
	return c.writeJSON("measurement-namespace.json", map[string]string{namespacePrefixKey: state.prefix})
}

func openCampaign(config campaignConfig) (*campaign, error) {
	if err := privateDirectory(config.Output); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(config.Output)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	c := &campaign{config: config, root: root, connections: make(map[string]*grpc.ClientConn)}
	if err := c.connect(); err != nil {
		c.close()
		return nil, err
	}
	if err := c.writeJSON("config.json", config); err != nil {
		c.close()
		return nil, err
	}
	return c, nil
}

func (c *campaign) connect() error {
	voters, err := validateVoters(c.config.Voters)
	if err != nil {
		return err
	}
	options, err := clientOptions(c.config.TLS, false)
	if err != nil {
		return err
	}
	for _, voter := range voters {
		conn, err := grpc.NewClient("passthrough:///"+voter, options...)
		if err != nil {
			return errors.WithStack(err)
		}
		c.connections[voter] = conn
	}
	if c.connections[c.config.Endpoint] == nil {
		return fmt.Errorf("fixed endpoint is not a voter")
	}
	return nil
}

func (c *campaign) close() {
	for _, conn := range c.connections {
		_ = conn.Close()
	}
	_ = c.root.Close()
}

func (c *campaign) initialize(ctx context.Context) error {
	if err := c.stable(ctx, true); err != nil {
		return err
	}
	prefix := fmt.Sprintf("bench1535/%s-%d/", c.config.Cell, time.Now().UnixNano())
	state, err := seedState(ctx, c.connections[c.config.Endpoint], prefix, c.config.Cell)
	if err != nil {
		return err
	}
	c.state = state
	if err := c.writeJSON("initial.json", state.initial); err != nil {
		return err
	}
	if err := c.writeJSON("namespace.json", map[string]string{namespacePrefixKey: prefix}); err != nil {
		return err
	}
	// The first versioned read performs activation outside all measured windows.
	record := new(eventRecord)
	if !state.refresh(ctx, 0, 0, record) {
		return fmt.Errorf("versioned-read activation failed")
	}
	return c.stable(ctx, false)
}

func (c *campaign) writeJSON(name string, value any) error {
	body, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return errors.WithStack(err)
	}
	return privateFile(filepath.Join(c.config.Output, name), body)
}

func (c *campaign) calibrate(ctx context.Context) (int, error) {
	low, high := 0, 16
	for {
		passed, err := c.calibrationTrial(ctx, high)
		if err != nil {
			return 0, err
		}
		if !passed {
			break
		}
		low = high
		if high >= maximumRate {
			return 0, fmt.Errorf("calibration did not reach capacity bound")
		}
		high *= 2
	}
	if low == 0 {
		return 0, fmt.Errorf("control cannot sustain initial 16/s rate")
	}
	for float64(high-low)/float64(low) > calibrationTolerance {
		middle := (low + high) / bisectionDivisor
		if middle == low {
			break
		}
		passed, err := c.calibrationTrial(ctx, middle)
		if err != nil {
			return 0, err
		}
		if passed {
			low = middle
		} else {
			high = middle
		}
	}
	return low, c.writeJSON("calibration.json", map[string]int{"highest_passing": low, "lowest_failing": high})
}

func (c *campaign) calibrationTrial(ctx context.Context, rate int) (bool, error) {
	name := fmt.Sprintf("calibration-%d", rate)
	if err := c.seedCalibration(ctx, name); err != nil {
		return false, err
	}
	warmup, err := c.window(ctx, trialSpec{Name: name + "-warm", Arm: armFresh, Cell: c.config.Cell, Rate: rate, Duration: c.config.Warmup, Seed: traceSeed})
	if err != nil {
		return false, err
	}
	if warmup.Unknown > 0 {
		if err := c.seedCalibration(ctx, name+"-postwarm"); err != nil {
			return false, err
		}
	}
	summary, err := c.window(ctx, trialSpec{Name: name, Arm: armFresh, Cell: c.config.Cell, Rate: rate, Duration: c.config.Duration, Seed: traceSeed})
	if err != nil {
		return false, err
	}
	// Failed calibration windows are diagnostics only. Each subsequent trial
	// uses a new namespace after all prior receiver work has drained.
	return summary.calibrationPass(), nil
}

func (c *campaign) seedCalibration(ctx context.Context, name string) error {
	state, err := seedState(ctx, c.connections[c.config.Endpoint], fmt.Sprintf("bench1535/%s-%d/", name, time.Now().UnixNano()), c.config.Cell)
	if err != nil {
		return err
	}
	c.state = state
	if err := c.writeJSON(name+".initial.json", state.initial); err != nil {
		return err
	}
	return c.writeJSON(name+".namespace.json", map[string]string{namespacePrefixKey: state.prefix})
}

func (c *campaign) pairs(ctx context.Context, rate int) error {
	plan := c.pairPlan(rate)
	if err := c.writeJSON("frozen-plan.json", plan); err != nil {
		return err
	}
	for _, spec := range plan {
		summary, err := c.window(ctx, spec)
		if err != nil {
			return err
		}
		if summary.Unknown > 0 {
			return fmt.Errorf("measurement/warmup has unknown writes; no accepted decision result")
		}
	}
	return nil
}

func (c *campaign) pairPlan(rate int) []trialSpec {
	var plan []trialSpec
	for pair := 0; pair < c.config.Pairs; pair++ {
		arms := []string{armFresh, armCAS}
		if pair%2 != 0 {
			arms[0], arms[1] = arms[1], arms[0]
		}
		for _, arm := range arms {
			seed := traceSeed + uint64(pair)
			warm := trialSpec{Name: fmt.Sprintf("pair-%02d-%s-warm", pair, arm), Arm: arm, Cell: c.config.Cell, Rate: rate, Duration: c.config.Warmup, Seed: seed}
			plan = append(plan, warm)
			measured := warm
			measured.Name, measured.Duration = fmt.Sprintf("pair-%02d-%s", pair, arm), c.config.Duration
			plan = append(plan, measured)
		}
	}
	return plan
}
