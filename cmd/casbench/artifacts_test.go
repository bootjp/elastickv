package main

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCASVerdictCountersRequireExactRejectionGuards(t *testing.T) {
	t.Parallel()
	const source = `package kv
func compareAndStageCAS() error {
 if commitTS <= watermark { return errors.WithStack(store.NewWriteConflictError(mut.Key)) }
 if head.TS > startTS { return errors.WithStack(store.NewWriteConflictError(mut.Key)) }
 return nil
}`
	file, err := parser.ParseFile(token.NewFileSet(), "cas.go", source, 0)
	require.NoError(t, err)
	require.NoError(t, patchCASVerdictCounters(file))
	var body bytes.Buffer
	require.NoError(t, format.Node(&body, token.NewFileSet(), file))
	require.Contains(t, body.String(), "cas_timestamp_fence_rejections")
	require.Contains(t, body.String(), "cas_start_ts_occ_rejections")
	for _, changed := range []string{
		strings.ReplaceAll(source, "commitTS <= watermark", "commitTS < watermark"),
		strings.ReplaceAll(source, "head.TS > startTS", "head.TS >= startTS"),
		strings.ReplaceAll(source, "store.NewWriteConflictError(mut.Key)", "store.ErrWriteConflict"),
	} {
		file, err := parser.ParseFile(token.NewFileSet(), "cas.go", changed, 0)
		require.NoError(t, err)
		require.Error(t, patchCASVerdictCounters(file), "changed rejection semantics cannot silently relabel counters")
	}
}

func TestOverlayIsExplicitAndFailsOnAnchorDrift(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("../..")
	require.NoError(t, err)
	path := filepath.Join(root, "internal/server/raft_servers.go")
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	output := filepath.Join(t.TempDir(), "overlay")
	require.NoError(t, makeOverlay(root, output))
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.NotContains(t, string(after), "internal/casbenchmark")
	manifest, err := os.ReadFile(filepath.Join(output, "sha256.json"))
	require.NoError(t, err)
	var hashes map[string]string
	require.NoError(t, json.Unmarshal(manifest, &hashes))
	for name, expected := range hashes {
		body, err := os.ReadFile(filepath.Join(output, name))
		require.NoError(t, err)
		digest := sha256.Sum256(body)
		require.Equal(t, expected, hex.EncodeToString(digest[:]))
	}
	methods, err := os.ReadFile(filepath.Join(output, "internal/clusterbootstrap/public_methods.go"))
	require.NoError(t, err)
	require.Contains(t, string(methods), "/benchmark.FencedOnePhase/Fresh")
	require.Contains(t, string(methods), "/benchmark.FencedOnePhase/Window")
	classifier, err := os.ReadFile(filepath.Join(output, "kv/fsm_append_batch.go"))
	require.NoError(t, err)
	require.Contains(t, string(classifier), "if benchmeter.ApplyOnlyCAS() {")
	walCounters, err := os.ReadFile(filepath.Join(output, "internal/raftengine/etcd/wal_store.go"))
	require.NoError(t, err)
	require.Contains(t, string(walCounters), "raft_wal_entry_save_attempts")
	require.Error(t, makeOverlay(root, output), "artifacts are never overwritten")
	require.Error(t, makeOverlay(t.TempDir(), filepath.Join(t.TempDir(), "missing")))
}

func TestCASPredicateCounterIncludesLostCallbacks(t *testing.T) {
	t.Parallel()
	const source = `package kv
func compareAndStageCAS() error { return ErrCASMismatch }
`
	file, err := parser.ParseFile(token.NewFileSet(), "cas.go", source, 0)
	require.NoError(t, err)
	require.NoError(t, patchCASPredicateResult(file))
	var body bytes.Buffer
	require.NoError(t, format.Node(&body, token.NewFileSet(), file))
	require.Contains(t, body.String(), "(benchVerdict error)")
	require.Contains(t, body.String(), "defer func()")
	require.Contains(t, body.String(), "benchmarkRecordCASPredicateVerdict(benchVerdict)")
	require.Contains(t, body.String(), "return ErrCASMismatch")
	require.Error(t, patchCASPredicateResult(file), "changed/named signatures require explicit instrumentation review")
}

func TestCASPrecheckHintCounterRequiresExactBindings(t *testing.T) {
	t.Parallel()
	const source = `package kv
func adaptiveVersionCASMismatch() bool {
 head, err := store.GetVersionAt(ctx, group.Store, mut.Key, ts)
 return casPrecheckDiffers(head, mut.ExpectedCommitTs, err)
}`
	file, err := parser.ParseFile(token.NewFileSet(), "cas.go", source, 0)
	require.NoError(t, err)
	require.NoError(t, patchCASPrecheckHint(file))
	var body bytes.Buffer
	require.NoError(t, format.Node(&body, token.NewFileSet(), file))
	require.Contains(t, body.String(), "benchmarkRecordCASPrecheckHint(head, mut.ExpectedCommitTs, err)")
	for _, changed := range []string{strings.ReplaceAll(source, "head, err :=", "other, err :="), strings.ReplaceAll(source, "store.GetVersionAt", "store.GetAt")} {
		file, err := parser.ParseFile(token.NewFileSet(), "cas.go", changed, 0)
		require.NoError(t, err)
		require.Error(t, patchCASPrecheckHint(file))
	}
}

func TestPKIBindsExactMembersAndVerifiableTLS(t *testing.T) {
	t.Parallel()
	output := filepath.Join(t.TempDir(), "pki")
	addresses := "192.0.2.1:50051,192.0.2.2:50051,192.0.2.3:50051"
	require.NoError(t, preparePKI(addresses, output, "/test/ops"))
	require.Error(t, preparePKI(addresses, output, "/test/ops"))
	body, err := os.ReadFile(filepath.Join(output, "experiment.json"))
	require.NoError(t, err)
	var exp experiment
	require.NoError(t, json.Unmarshal(body, &exp))
	require.Len(t, exp.Nodes, voterCount)
	for _, node := range exp.Nodes {
		dir := filepath.Join(output, node.Name)
		credentials, err := verifiedClientCredentials(dir)
		require.NoError(t, err)
		require.NotNil(t, credentials)
		pair, err := tls.LoadX509KeyPair(filepath.Join(dir, "node.crt"), filepath.Join(dir, "node.key"))
		require.NoError(t, err)
		cert, err := x509.ParseCertificate(pair.Certificate[0])
		require.NoError(t, err)
		require.NoError(t, cert.VerifyHostname("localhost"))
		ca, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
		require.NoError(t, err)
		block, _ := pem.Decode(ca)
		require.NotNil(t, block)
		root, err := x509.ParseCertificate(block.Bytes)
		require.NoError(t, err)
		roots := x509.NewCertPool()
		roots.AddCert(root)
		_, err = cert.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
		require.NoError(t, err)
		info, err := os.Stat(filepath.Join(dir, "node.key"))
		require.NoError(t, err)
		require.Equal(t, os.FileMode(privateFileMode), info.Mode().Perm())
		require.NotEmpty(t, node.MemberID, "identities use decimal strings without float rounding")
	}
	require.Error(t, preparePKI("192.0.2.1:1,192.0.2.1:1,192.0.2.3:1", filepath.Join(t.TempDir(), "invalid"), "/ops"))
	require.Error(t, preparePKI(addresses, filepath.Join(t.TempDir(), "invalid"), "relative"))
}
