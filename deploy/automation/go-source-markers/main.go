// Command go-source-markers extracts package-scope persistence markers without
// type checking, importing dependencies, or executing the inspected source.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/scanner"
	"go/token"
	"io"
	"os"
	"strings"
)

type marker struct {
	Expression *string `json:"expression"`
	Literal    bool    `json:"literal"`
	Kind       string  `json:"kind"`
	Type       *string `json:"type"`
	Count      int     `json:"count"`
}

func isMarker(name string) bool {
	n := strings.ToLower(name)
	if strings.Contains(n, "magic") {
		return true
	}
	if !strings.Contains(n, "version") {
		return false
	}
	for _, part := range []string{"format", "schema", "snapshot", "codec", "wire", "disk", "hlc", "mvcc", "pebble"} {
		if strings.Contains(n, part) {
			return true
		}
	}
	return false
}

func nodeText(files *token.FileSet, node ast.Node) *string {
	if node == nil {
		return nil
	}
	var buffer bytes.Buffer
	if err := format.Node(&buffer, files, node); err != nil {
		return nil
	}
	text := buffer.String()
	return &text
}

func parseSource(source []byte) (*token.FileSet, *ast.File, bool) {
	files := token.NewFileSet()
	var scan scanner.Scanner
	scan.Init(files.AddFile("tokens.go", -1, len(source)), source, nil, 0)
	if _, first, _ := scan.Scan(); first != token.PACKAGE {
		// Declaration-only audit fixtures have an implicit package clause.
		source = append([]byte("package audit\n"), source...)
	}
	file, err := parser.ParseFile(files, "source.go", source, parser.AllErrors)
	return files, file, err == nil
}

func markers(source []byte) map[string]marker {
	files, file, valid := parseSource(source)
	result := make(map[string]marker)
	if file == nil {
		return result
	}
	for _, decl := range file.Decls {
		group, ok := decl.(*ast.GenDecl)
		if !ok || (group.Tok != token.CONST && group.Tok != token.VAR) {
			continue
		}
		for _, spec := range group.Specs {
			value, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			collectValueMarkers(files, value, group.Tok, valid, result)
		}
	}
	return result
}

func collectValueMarkers(files *token.FileSet, value *ast.ValueSpec, kind token.Token, valid bool, result map[string]marker) {
	for index, name := range value.Names {
		if !isMarker(name.Name) {
			continue
		}
		m := marker{Kind: kind.String(), Type: nodeText(files, value.Type), Count: result[name.Name].Count + 1}
		if valid && len(value.Values) == len(value.Names) {
			m.Expression = nodeText(files, value.Values[index])
			m.Literal = literalExpression(value.Values[index])
		}
		result[name.Name] = m
	}
}

func literalExpression(expression ast.Expr) bool {
	switch value := expression.(type) {
	case *ast.BasicLit:
		return true
	case *ast.ParenExpr:
		return literalExpression(value.X)
	case *ast.UnaryExpr:
		return (value.Op == token.ADD || value.Op == token.SUB || value.Op == token.XOR) && literalExpression(value.X)
	case *ast.BinaryExpr:
		return literalExpression(value.X) && literalExpression(value.Y)
	default:
		return false
	}
}

type sourceAnalysis struct {
	Markers map[string]marker `json:"markers"`
	Types   []string          `json:"types"`
}

func analyze(source []byte) sourceAnalysis {
	result := sourceAnalysis{Markers: markers(source)}
	_, file, _ := parseSource(source)
	if file == nil {
		return result
	}
	for _, decl := range file.Decls {
		group, ok := decl.(*ast.GenDecl)
		if !ok || group.Tok != token.TYPE {
			continue
		}
		for _, spec := range group.Specs {
			if declared, ok := spec.(*ast.TypeSpec); ok {
				result.Types = append(result.Types, declared.Name.Name)
			}
		}
	}
	return result
}

func main() {
	const maxSourceBytes = 2 * 1024 * 1024
	source, err := io.ReadAll(io.LimitReader(os.Stdin, maxSourceBytes+1))
	if err != nil || len(source) > maxSourceBytes {
		fmt.Fprintln(os.Stderr, "source exceeds parser input limit or could not be read")
		os.Exit(1)
	}
	if err := json.NewEncoder(os.Stdout).Encode(analyze(source)); err != nil {
		fmt.Fprintln(os.Stderr, "cannot encode markers:", err)
		os.Exit(1)
	}
}
