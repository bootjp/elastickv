package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"

	"github.com/cockroachdb/errors"
)

const meterImport = "github.com/bootjp/elastickv/internal/casbenchmark/meter"

type overlayBuilder struct {
	root, output string
	replace      map[string]string
	digests      map[string]string
}

func makeOverlay(root, output string) error {
	b, err := newOverlayBuilder(root, output)
	if err != nil {
		return err
	}
	return b.generate()
}

func newOverlayBuilder(root, output string) (*overlayBuilder, error) {
	if output == "" {
		return nil, fmt.Errorf("output directory is required")
	}
	var err error
	root, err = filepath.Abs(root)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	output, err = filepath.Abs(output)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if err := privateDirectory(output); err != nil {
		return nil, errors.WithStack(err)
	}
	return &overlayBuilder{root: root, output: output, replace: make(map[string]string), digests: make(map[string]string)}, nil
}

func (b *overlayBuilder) generate() error {
	if err := b.patch("internal/server/raft_servers.go", patchBenchmarkServer); err != nil {
		return errors.WithStack(err)
	}
	if err := b.patch("internal/clusterbootstrap/public_methods.go", patchBenchmarkMethods); err != nil {
		return err
	}
	if err := b.patch("store/lsm_store.go", patchBenchmarkFS); err != nil {
		return err
	}
	for path, functions := range map[string]map[string]string{
		"internal/raftengine/etcd/engine.go": {
			"LinearizableRead":               "benchmeter.Count(\"read_index_calls\", 1)",
			"VerifyLeader":                   "benchmeter.Count(\"verify_leader_calls\", 1)",
			"proposeWithTermAndTTLInlineCut": "benchmeter.Count(\"raft_proposal_calls\", 1); benchmeter.Count(\"raft_proposal_payload_bytes\", uint64(len(data)))",
			"applyCommitted":                 "benchmeter.Count(\"raft_committed_entries\", uint64(len(entries)))",
		},
		"internal/raftengine/etcd/wal_store.go": {
			"persistReadyToWAL": "benchmeter.Count(\"raft_wal_persist_attempts\", 1); benchmeter.Count(\"raft_wal_persist_entries\", uint64(len(rd.Entries)))",
		},
		"kv/fsm_append_batch.go": {
			"IsAppendBatchPayload": "if benchmeter.ApplyOnlyCAS() { return false }",
		},
		"kv/hlc.go": {
			"Next":            "benchmeter.Count(\"hlc_next_calls\", 1)",
			"NextFenced":      "benchmeter.Count(\"hlc_fenced_next_calls\", 1)",
			"NextBatchFenced": "benchmeter.Count(\"hlc_fenced_batch_calls\", 1)",
		},
		"kv/transaction.go": {
			"submitUserProposal":      "benchmarkRecordSubmission(reqs, data)",
			"interpretProposalResult": "benchmarkRecordProposalResult(result, reqs)",
		},
		"kv/fsm.go": {
			"applyDecodedRequests": "benchmarkRecordApply(reqs)",
		},
		"kv/fsm_cas.go": {
			"applyCASEntry":      "benchmarkRecordApply(reqs)",
			"compareAndStageCAS": "benchmeter.Count(\"cas_predicate_checks\", 1)",
		},
		"kv/sharded_coordinator.go": {

			"RunHLCLeaseRenewal": "if benchmeter.Preparing() { <-ctx.Done(); return }",
		},
		"kv/version_cas_precheck.go": {
			"WithAdaptiveVersionCASPrecheck": "if benchmeter.ApplyOnlyCAS() { return c }; benchmeter.EnableAdaptiveCAS()",
			"adaptiveVersionCASMismatch":     "benchmeter.Count(\"cas_precheck_hint_reads\", 1)",
			"readCASPrecheckHead":            "benchmeter.Count(\"cas_precheck_fenced_reads\", 1)",
		},
		"internal/server/shutdown.go": {
			"arm": "if benchmeter.Preparing() { return }",
		},
	} {
		if err := b.patch(path, func(_ *token.FileSet, file *ast.File) error {
			return patchBenchmarkFunctions(path, file, functions)
		}); err != nil {
			return errors.WithStack(err)
		}
	}
	if err := b.save("kv/cas_benchmark_overlay.go", []byte(verdictOverlay)); err != nil {
		return errors.WithStack(err)
	}
	return b.manifests()
}

func patchBenchmarkFunctions(path string, file *ast.File, functions map[string]string) error {
	if err := instrumentFunctions(file, functions); err != nil {
		return err
	}
	switch path {
	case "internal/raftengine/etcd/wal_store.go":
		return patchRaftWALEntrySaveCounter(file)
	case "kv/fsm_cas.go":
		if err := patchCASVerdictCounters(file); err != nil {
			return err
		}
		return patchCASPredicateResult(file)
	case "kv/version_cas_precheck.go":
		return patchCASPrecheckHint(file)
	default:
		return nil
	}
}

func patchBenchmarkMethods(_ *token.FileSet, file *ast.File) error {
	count := 0
	ast.Inspect(file, func(node ast.Node) bool {
		fn, ok := node.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "BootstrapPublicGRPCMethods" {
			return true
		}
		for _, statement := range fn.Body.List {
			ret, ok := statement.(*ast.ReturnStmt)
			if !ok || len(ret.Results) != 1 {
				continue
			}
			name, ok := ret.Results[0].(*ast.Ident)
			if !ok || name.Name != "methods" {
				continue
			}
			args := []ast.Expr{name}
			for _, method := range []string{"Fresh", "Acquire", "Commit", "Cancel", "Window", "Seed"} {
				args = append(args, &ast.BasicLit{Kind: token.STRING, Value: strconv.Quote("/benchmark.FencedOnePhase/" + method)})
			}
			ret.Results[0] = &ast.CallExpr{Fun: ast.NewIdent("append"), Args: args}
			count++
		}
		return false
	})
	if count != 1 {
		return fmt.Errorf("expected one benchmark public-method anchor, found %d", count)
	}
	return nil
}

func (b *overlayBuilder) manifests() error {
	for name, value := range map[string]any{"overlay.json": map[string]any{"Replace": b.replace}, "sha256.json": b.digests} {
		if err := privateJSON(filepath.Join(b.output, name), value); err != nil {
			return err
		}
	}
	return nil
}

func (b *overlayBuilder) patch(path string, edit func(*token.FileSet, *ast.File) error) error {
	set := token.NewFileSet()
	file, err := parser.ParseFile(set, filepath.Join(b.root, path), nil, parser.ParseComments)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := edit(set, file); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	ast.SortImports(set, file)
	var data bytes.Buffer
	if err := format.Node(&data, set, file); err != nil {
		return errors.WithStack(err)
	}
	return b.save(path, data.Bytes())
}

func (b *overlayBuilder) save(path string, data []byte) error {
	target := filepath.Join(b.output, path)
	root, err := os.OpenRoot(b.output)
	if err != nil {
		return errors.WithStack(err)
	}
	defer root.Close()
	if err := root.MkdirAll(filepath.Dir(path), privateDirectoryMode); err != nil {
		return errors.WithStack(err)
	}
	if err := privateFile(target, data); err != nil {
		return errors.WithStack(err)
	}
	b.replace[filepath.Join(b.root, path)] = target
	digest := sha256.Sum256(data)
	b.digests[path] = hex.EncodeToString(digest[:])
	return nil
}

func statements(source string) ([]ast.Stmt, error) {
	file, err := parser.ParseFile(token.NewFileSet(), "statements.go", "package p; func f(){"+source+"}", 0)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	fn, ok := file.Decls[0].(*ast.FuncDecl)
	if !ok {
		return nil, fmt.Errorf("invalid instrumentation block")
	}
	return fn.Body.List, nil
}

func instrumentFunctions(file *ast.File, functions map[string]string) error {
	seen := make(map[string]int)
	needsMeter := false
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		if source, found := functions[fn.Name.Name]; found {
			added, err := statements(source)
			if err != nil {
				return errors.WithStack(err)
			}
			fn.Body.List = append(added, fn.Body.List...)
			needsMeter = needsMeter || referencesMeter(added)
			seen[fn.Name.Name]++
		}
	}
	for name := range functions {
		if seen[name] != 1 {
			return fmt.Errorf("instrumentation requires exactly one %s, found %d", name, seen[name])
		}
	}
	if needsMeter {
		addNamedImport(file, "benchmeter", meterImport)
	}
	return nil
}

func referencesMeter(statements []ast.Stmt) bool {
	found := false
	for _, statement := range statements {
		ast.Inspect(statement, func(node ast.Node) bool {
			name, ok := node.(*ast.Ident)
			if ok && name.Name == "benchmeter" {
				found = true
			}
			return true
		})
	}
	return found
}

func patchBenchmarkFS(_ *token.FileSet, file *ast.File) error {
	count := 0
	ast.Inspect(file, func(node ast.Node) bool {
		fn, ok := node.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "defaultPebbleOptionsWithCache" {
			return true
		}
		ast.Inspect(fn.Body, func(node ast.Node) bool {
			field, ok := node.(*ast.KeyValueExpr)
			if !ok {
				return true
			}
			name, ok := field.Key.(*ast.Ident)
			if ok && name.Name == "FS" {
				field.Value = &ast.CallExpr{Fun: &ast.SelectorExpr{X: ast.NewIdent("benchmeter"), Sel: ast.NewIdent("WrapFS")}, Args: []ast.Expr{field.Value}}
				count++
			}
			return true
		})
		return false
	})
	if count != 1 {
		return fmt.Errorf("expected one benchmark filesystem anchor, found %d", count)
	}
	addNamedImport(file, "benchmeter", meterImport)
	return patchStoreFenceCounter(file)
}

func namedFunction(file *ast.File, name string) (*ast.FuncDecl, error) {
	var found *ast.FuncDecl
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && fn.Name.Name == name {
			if found != nil {
				return nil, fmt.Errorf("ambiguous function %s", name)
			}
			found = fn
		}
	}
	if found == nil || found.Body == nil {
		return nil, fmt.Errorf("missing function %s", name)
	}
	return found, nil
}

func expressionName(expr ast.Expr) string {
	switch value := expr.(type) {
	case *ast.Ident:
		return value.Name
	case *ast.SelectorExpr:
		return expressionName(value.X) + "." + value.Sel.Name
	default:
		return ""
	}
}

func patchCASVerdictCounters(file *ast.File) error {
	fn, err := namedFunction(file, "compareAndStageCAS")
	if err != nil {
		return err
	}
	guards := map[string]string{"commitTS<=watermark": "cas_timestamp_fence_rejections", "head.TS>startTS": "cas_start_ts_occ_rejections"}
	for _, statement := range fn.Body.List {
		branch, ok := statement.(*ast.IfStmt)
		if !ok {
			continue
		}
		condition, ok := branch.Cond.(*ast.BinaryExpr)
		if !ok {
			continue
		}
		signature := expressionName(condition.X) + condition.Op.String() + expressionName(condition.Y)
		if counter, found := guards[signature]; found {
			if len(branch.Body.List) != 1 || !conflictReturn(branch.Body.List[0]) {
				return fmt.Errorf("changed CAS rejection guard %s", signature)
			}
			added, err := statements("benchmeter.Count(" + strconv.Quote(counter) + ", 1)")
			if err != nil {
				return err
			}
			branch.Body.List = append(added, branch.Body.List...)
			delete(guards, signature)
		}
	}
	if len(guards) != 0 {
		return fmt.Errorf("missing CAS rejection guard")
	}
	return nil
}

func conflictReturn(statement ast.Stmt) bool {
	ret, ok := statement.(*ast.ReturnStmt)
	if !ok {
		return false
	}
	found := false
	ast.Inspect(ret, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		name := expressionName(call.Fun)
		if name == "NewWriteConflictError" || name == "store.NewWriteConflictError" {
			found = true
		}
		return true
	})
	return found
}

func patchCASPredicateResult(file *ast.File) error {
	fn, err := namedFunction(file, "compareAndStageCAS")
	if err != nil {
		return err
	}
	if fn.Type.Results == nil || len(fn.Type.Results.List) != 1 || len(fn.Type.Results.List[0].Names) != 0 || expressionName(fn.Type.Results.List[0].Type) != "error" {
		return fmt.Errorf("CAS predicate result signature changed")
	}
	fn.Type.Results.List[0].Names = []*ast.Ident{ast.NewIdent("benchVerdict")}
	added, err := statements("defer func(){ benchmarkRecordCASPredicateVerdict(benchVerdict) }()")
	if err != nil {
		return err
	}
	fn.Body.List = append(added, fn.Body.List...)
	return nil
}

func patchCASPrecheckHint(file *ast.File) error {
	fn, err := namedFunction(file, "adaptiveVersionCASMismatch")
	if err != nil {
		return err
	}
	count := 0
	var body []ast.Stmt
	for _, statement := range fn.Body.List {
		body = append(body, statement)
		if !isCASPrecheckHint(statement) {
			continue
		}
		added, err := statements("benchmarkRecordCASPrecheckHint(head, mut.ExpectedCommitTs, err)")
		if err != nil {
			return err
		}
		body = append(body, added...)
		count++
	}
	if count != 1 {
		return fmt.Errorf("expected one CAS hint read, found %d", count)
	}
	fn.Body.List = body
	return nil
}

func isCASPrecheckHint(statement ast.Stmt) bool {
	assign, ok := statement.(*ast.AssignStmt)
	if !ok || len(assign.Rhs) != 1 || len(assign.Lhs) != 2 {
		return false
	}
	call, ok := assign.Rhs[0].(*ast.CallExpr)
	return ok && expressionName(call.Fun) == "store.GetVersionAt" &&
		expressionName(assign.Lhs[0]) == "head" && expressionName(assign.Lhs[1]) == "err"
}

func patchStoreFenceCounter(file *ast.File) error {
	fn, err := namedFunction(file, "checkCommitTSFence")
	if err != nil {
		return err
	}
	added, err := statements("benchmeter.Count(\"store_timestamp_fence_rejections\", 1)")
	if err != nil {
		return err
	}
	count := 0
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		block, ok := node.(*ast.BlockStmt)
		if !ok {
			return true
		}
		var updated []ast.Stmt
		for _, statement := range block.List {
			if conflictReturn(statement) {
				updated = append(updated, added...)
				count++
			}
			updated = append(updated, statement)
		}
		block.List = updated
		return true
	})
	if count != 1 {
		return fmt.Errorf("expected one store timestamp-fence rejection, found %d", count)
	}
	return nil
}

func patchBenchmarkServer(set *token.FileSet, file *ast.File) error {
	count := 0
	var patchErr error
	ast.Inspect(file, func(node ast.Node) bool {
		block, ok := node.(*ast.BlockStmt)
		if !ok {
			return true
		}
		for i, statement := range block.List {
			if !isServerAssignment(statement) {
				continue
			}
			before, err := statements("serverOptions = append(serverOptions, grpc.ChainUnaryInterceptor(benchmeter.Unary), grpc.StatsHandler(benchmeter.WireStats{}))")
			if err != nil {
				patchErr = err
				return false
			}
			after, err := statements("benchfrontend.Register(gs, shardStore, coordinate, readTracker, clusterbootstrap.BootstrapRequestAdmissionForCoordinator(coordinate))")
			if err != nil {
				patchErr = err
				return false
			}
			updated := append([]ast.Stmt{}, block.List[:i]...)
			updated = append(updated, before...)
			updated = append(updated, statement)
			updated = append(updated, after...)
			block.List = append(updated, block.List[i+1:]...)
			count++
			return false
		}
		return true
	})
	if patchErr != nil {
		return patchErr
	}
	if count != 1 {
		return fmt.Errorf("expected one benchmark registration anchor, found %d", count)
	}
	addNamedImport(file, "benchmeter", meterImport)
	addNamedImport(file, "benchfrontend", "github.com/bootjp/elastickv/internal/casbenchmark")
	return nil
}

func isServerAssignment(statement ast.Stmt) bool {
	assign, ok := statement.(*ast.AssignStmt)
	if !ok || len(assign.Lhs) != 1 || len(assign.Rhs) != 1 {
		return false
	}
	name, ok := assign.Lhs[0].(*ast.Ident)
	if !ok || name.Name != "gs" {
		return false
	}
	call, ok := assign.Rhs[0].(*ast.CallExpr)
	if !ok {
		return false
	}
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "NewServer" {
		return false
	}
	qualifier, ok := selector.X.(*ast.Ident)
	return ok && qualifier.Name == "grpc"
}

func addNamedImport(file *ast.File, name, path string) {
	for _, imported := range file.Imports {
		if imported.Path.Value == strconv.Quote(path) {
			return
		}
	}
	spec := &ast.ImportSpec{Name: ast.NewIdent(name), Path: &ast.BasicLit{Kind: token.STRING, Value: strconv.Quote(path)}}
	file.Imports = append(file.Imports, spec)
	for _, decl := range file.Decls {
		if group, ok := decl.(*ast.GenDecl); ok && group.Tok == token.IMPORT {
			if !group.Lparen.IsValid() {
				group.Lparen = group.Pos()
			}
			group.Specs = append(group.Specs, spec)
			return
		}
	}
	file.Decls = append([]ast.Decl{&ast.GenDecl{Tok: token.IMPORT, Specs: []ast.Spec{spec}}}, file.Decls...)
}

const verdictOverlay = `package kv
import (
 "bytes"
 "github.com/bootjp/elastickv/internal/casbenchmark/meter"
 "github.com/bootjp/elastickv/internal/raftengine"
 pb "github.com/bootjp/elastickv/proto"
 "github.com/bootjp/elastickv/store"
 "github.com/cockroachdb/errors"
)
func benchmarkNamespace(reqs []*pb.Request) string {
 for _, req := range reqs {
  for _, mutation := range req.GetMutations() {
   if bytes.HasPrefix(mutation.GetKey(), []byte("bench1535/")) { return "benchmark/" }
  }
 }
 return "background/"
}
func benchmarkRecordSubmission(reqs []*pb.Request, data []byte) {
 ns := benchmarkNamespace(reqs)
 meter.Count(ns+"data_submission_attempts", 1)
 meter.Count(ns+"data_submission_payload_bytes", uint64(len(data)))
}
func benchmarkRecordApply(reqs []*pb.Request) {
 ns := benchmarkNamespace(reqs)
 meter.Count(ns+"data_apply_entries", 1)
 meter.Count(ns+"data_apply_requests", uint64(len(reqs)))
 for _, req := range reqs {
  meter.Count(ns+"data_apply_mutations", uint64(len(req.GetMutations())))
  for _, mutation := range req.GetMutations() {
   if bytes.HasPrefix(mutation.GetKey(), []byte("bench1535/")) {
    meter.Count("benchmark/data_apply_user_mutations", 1)
   } else { meter.Count(ns+"data_apply_aux_mutations", 1) }
  }
 }
}
func benchmarkRecordProposalResult(result *raftengine.ProposalResult, reqs []*pb.Request) {
 if result == nil { return }
 ns := benchmarkNamespace(reqs)
 record := func(err error) {
  reason := "success"
  switch {
  case err == nil:
  case errors.Is(err, ErrCASMismatch): reason = "exact_mismatch"
  case errors.Is(err, ErrTxnLocked): reason = "locked"
  case errors.Is(err, ErrRouteWriteFenced): reason = "route_fenced"
  case errors.Is(err, store.ErrWriteConflict):
   reason = "write_conflict"
  default: reason = "other"
  }
  meter.Count(ns+"apply_verdict/"+reason, 1)
 }
 switch response := result.Response.(type) {
 case nil: record(nil)
 case error: record(response)
 case *fsmApplyResponse: for _, err := range response.results { record(err) }
 }
}
func benchmarkRecordCASPredicateVerdict(err error) {
 reason := "other"
 switch {
 case err == nil: reason = "success"
 case errors.Is(err, ErrCASMismatch): reason = "mismatch"
 case errors.Is(err, ErrTxnLocked): reason = "locked"
 case errors.Is(err, store.ErrWriteConflict): reason = "write_conflict"
 }
 meter.Count("cas_predicate_verdict/"+reason, 1)
}
func benchmarkRecordCASPrecheckHint(head store.VersionedValue, expected uint64, err error) {
 reason := "error"
 switch {
 case errors.Is(err, store.ErrKeyNotFound): reason = "missing"
 case err == nil && head.TS == expected: reason = "match"
 case err == nil: reason = "different"
 }
 meter.Count("cas_precheck_hint/"+reason, 1)
}
`
