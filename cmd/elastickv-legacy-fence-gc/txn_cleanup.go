package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"io"
	"os"
	"strings"

	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

const txnCleanupPlanMode = 0600

// Each byte consumes two hex digits plus room for a CRLF line ending.
const txnCleanupLineEndingBytes = len("\r\n")
const txnCleanupHexDigitsPerByte = 2
const maxTxnCleanupKeysFile = kv.MaxRedisTxnCleanupBatch * (txnCleanupHexDigitsPerByte*kv.MaxRedisTxnCleanupKeyBytes + txnCleanupLineEndingBytes)

// The JSON plan base64-encodes keys, scope, and candidate proofs.
const maxTxnCleanupPlanFile = 256 << 10

func runTxnCleanup(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	opts, keysFile, err := parseTxnCleanupFlags(args, stderr)
	if err != nil {
		return err
	}
	clients, err := openClients(opts)
	if err != nil {
		return err
	}
	defer clients.close()
	if opts.apply {
		return applyTxnCleanup(ctx, clients, opts, stdout)
	}
	keys, err := readTxnCleanupKeys(keysFile)
	if err != nil {
		return err
	}
	return inspectTxnCleanup(ctx, clients, opts, keys, stdout)
}

func parseTxnCleanupFlags(args []string, stderr io.Writer) (options, string, error) {
	var opts options
	var keysFile string
	fs := flag.NewFlagSet("elastickv-legacy-fence-gc txn-cleanup", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&opts.addresses, "endpoints", "", "Comma-separated admin host:port addresses for this Raft group")
	fs.StringVar(&opts.token, "admin-token-file", "", "File containing the admin bearer token")
	fs.StringVar(&opts.ca, "tls-ca", "", "PEM file with additional TLS roots")
	fs.StringVar(&opts.serverName, "tls-server-name", "", "TLS certificate name override")
	fs.BoolVar(&opts.plaintext, "plaintext-loopback", false, "Use plaintext only to literal loopback addresses")
	fs.Uint64Var(&opts.group, "group", 0, "Single Raft data-group ID")
	fs.StringVar(&keysFile, "keys", "", "File with up to 16 exact storage keys (hex, one per line), for inspection")
	fs.StringVar(&opts.plan, "plan", "", "New inspection plan or existing reviewed apply plan")
	fs.StringVar(&opts.legacyPrefix, "legacy-prefix", "", "Optional namespace of verified legacy bare Redis keys")
	fs.StringVar(&opts.protectedPrefix, "protect-prefix", "", "Exclude keys and transaction primaries containing this prefix")
	fs.BoolVar(&opts.apply, "apply", false, "Apply one previously reviewed plan")
	fs.StringVar(&opts.planSHA, "plan-sha256", "", "Reviewed plan SHA-256 (required with --apply)")
	if err := fs.Parse(args); err != nil {
		return opts, keysFile, errors.WithStack(err)
	}
	if fs.NArg() != 0 {
		return opts, keysFile, errors.New("unexpected positional arguments")
	}
	for _, field := range []string{opts.addresses, opts.token, opts.plan} {
		if field == "" {
			return opts, keysFile, errors.New("endpoints, admin token, group and plan are required")
		}
	}
	if opts.group == 0 {
		return opts, keysFile, errors.New("a nonzero group is required")
	}
	return opts, keysFile, validateTxnCleanupMode(opts, keysFile)
}

func validateTxnCleanupMode(opts options, keysFile string) error {
	if opts.apply != (opts.planSHA != "") || opts.apply == (keysFile != "") {
		return errors.New("inspection requires --keys; apply requires --apply and --plan-sha256")
	}
	if opts.apply && (opts.legacyPrefix != "" || opts.protectedPrefix != "") {
		return errors.New("prefixes must be set during inspection and reviewed in the plan")
	}
	return nil
}

func readTxnCleanupKeys(path string) ([][]byte, error) {
	data, err := readBoundedFile(path, maxTxnCleanupKeysFile)
	if err != nil {
		return nil, err
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	var keys [][]byte
	for scanner.Scan() {
		key, err := hex.DecodeString(scanner.Text())
		if err != nil || len(key) == 0 || len(key) > kv.MaxRedisTxnCleanupKeyBytes || len(keys) >= kv.MaxRedisTxnCleanupBatch {
			return nil, errors.New("invalid hex key or transaction cleanup batch size")
		}
		keys = append(keys, key)
	}
	if err := scanner.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	if len(keys) == 0 {
		return nil, errors.New("transaction cleanup keys are empty")
	}
	return keys, nil
}

func inspectTxnCleanup(ctx context.Context, clients *clientSet, opts options, keys [][]byte, out io.Writer) error {
	var plan *pb.RedisTxnCleanupPlan
	var err error
	req := &pb.InspectRedisTxnCleanupRequest{GroupId: opts.group, Keys: keys}
	if opts.legacyPrefix != "" || opts.protectedPrefix != "" {
		req.Scope = &pb.RedisTxnCleanupScope{LegacyPrefix: []byte(opts.legacyPrefix), ProtectedPrefix: []byte(opts.protectedPrefix)}
	}
	// Inspection is read-only and can search for the current leader.
	for index, conn := range clients.connections {
		rpc, cancel := clients.context(ctx)
		plan, err = pb.NewRedisTxnCleanupClient(conn).Inspect(rpc, req)
		cancel()
		if err == nil {
			clients.current = index
			break
		}
	}
	if err != nil {
		return errors.WithStack(err)
	}
	wire, err := protojson.MarshalOptions{Multiline: true}.Marshal(plan)
	if err != nil {
		return errors.WithStack(err)
	}
	file, err := os.OpenFile(opts.plan, os.O_CREATE|os.O_EXCL|os.O_WRONLY, txnCleanupPlanMode)
	if err != nil {
		return errors.WithStack(err)
	}
	_, writeErr := file.Write(wire)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	return errors.WithStack(json.NewEncoder(out).Encode(map[string]any{"pairs": len(plan.GetCandidates()), "plan_sha256": txnCleanupSHA(wire)}))
}

func applyTxnCleanup(ctx context.Context, clients *clientSet, opts options, out io.Writer) error {
	wire, err := readBoundedFile(opts.plan, maxTxnCleanupPlanFile)
	if err != nil {
		return err
	}
	if !strings.EqualFold(txnCleanupSHA(wire), opts.planSHA) {
		return errors.New("transaction cleanup plan digest mismatch")
	}
	var plan pb.RedisTxnCleanupPlan
	if err := protojson.Unmarshal(wire, &plan); err != nil {
		return errors.WithStack(err)
	}
	if plan.GetGroupId() != opts.group {
		return errors.New("transaction cleanup plan group mismatch")
	}
	// Apply uses only the explicitly directed endpoint. A timeout may have
	// happened after the entry committed, so operators must inspect again.
	if len(clients.connections) != 1 {
		return errors.New("apply requires one endpoint for the current leader")
	}
	rpc, cancel := clients.context(ctx)
	defer cancel()
	result, err := pb.NewRedisTxnCleanupClient(clients.connections[0]).Apply(rpc, &plan)
	if status.Code(err) == codes.Unavailable || status.Code(err) == codes.DeadlineExceeded {
		return errors.Wrap(err, "outcome may be unknown; inspect the exact keys before retrying")
	}
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(json.NewEncoder(out).Encode(map[string]uint32{"removed_pairs": result.GetRemovedPairs()}))
}

func txnCleanupSHA(wire []byte) string {
	digest := sha256.Sum256(wire)
	return hex.EncodeToString(digest[:])
}
