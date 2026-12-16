package main

import (
	"fmt"
	"go/ast"
)

// Count immediately before the actual Save, not before a possibly failing
// SaveSnap. This is an attempt counter, not a physical sync-success counter.
func patchRaftWALEntrySaveCounter(file *ast.File) error {
	fn, err := namedFunction(file, "persistReadySuffix")
	if err != nil {
		return err
	}
	added, err := statements("if len(rd.Entries) > 0 { benchmeter.Count(\"raft_wal_entry_save_attempts\", 1) }")
	if err != nil {
		return err
	}
	matches := 0
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		block, ok := node.(*ast.BlockStmt)
		if !ok {
			return true
		}
		for i, statement := range block.List {
			if !isRaftWALSave(statement) {
				continue
			}
			replacement := make([]ast.Stmt, 0, len(block.List)+len(added))
			replacement = append(replacement, block.List[:i]...)
			replacement = append(replacement, added...)
			replacement = append(replacement, block.List[i:]...)
			block.List = replacement
			matches++
			break
		}
		return true
	})
	if matches != 1 {
		return fmt.Errorf("entry WAL counter requires one exact Save call, found %d", matches)
	}
	return nil
}

func isRaftWALSave(statement ast.Stmt) bool {
	branch, ok := statement.(*ast.IfStmt)
	if !ok {
		return false
	}
	assignment, ok := branch.Init.(*ast.AssignStmt)
	if !ok || len(assignment.Rhs) != 1 {
		return false
	}
	call, ok := assignment.Rhs[0].(*ast.CallExpr)
	return ok && expressionName(call.Fun) == "persist.Save" && len(call.Args) == 2 &&
		expressionName(call.Args[0]) == "rd.HardState" && expressionName(call.Args[1]) == "rd.Entries"
}
