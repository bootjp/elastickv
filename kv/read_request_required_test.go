package kv

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadRequestRequiredReads(t *testing.T) {
	_, r := requestReadFixture(t)
	ctx := r.Context()
	snap, err := r.Latest(ctx, "required reads")
	require.NoError(t, err)
	exists, err := r.Exists(ctx, snap, []byte("key"))
	require.NoError(t, err)
	require.True(t, exists)
	keys, err := r.ScanKeys(ctx, snap, nil, nil, 1)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("key")}, keys)
	rows, err := r.ReverseScan(ctx, snap, nil, nil, 1)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, keys[0], rows[0].Key)
}

// These operations are part of MVCCStore. Optional ports are checked separately.
func TestReadRequestRequiredMethodsAvoidStoreAssertions(t *testing.T) {
	fs := token.NewFileSet()
	file, err := parser.ParseFile(fs, "read_request_ports.go", nil, 0)
	require.NoError(t, err)
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv == nil {
			continue
		}
		switch fn.Name.Name {
		case "Exists", "ScanKeys", "ReverseScan":
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				if assertion, ok := n.(*ast.TypeAssertExpr); ok {
					if field, ok := assertion.X.(*ast.SelectorExpr); ok && field.Sel.Name == "st" {
						t.Errorf("%s: call the required MVCCStore method directly", fs.Position(n.Pos()))
					}
				}
				return true
			})
		}
	}
}
