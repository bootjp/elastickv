package main

import "testing"

func TestMarkerLiteralInitializers(t *testing.T) {
	for _, test := range []struct {
		expression string
		literal    bool
	}{
		{expression: "1", literal: true},
		{expression: "0xff", literal: true},
		{expression: "(1 << 2) | 3", literal: true},
		{expression: "`EKV`", literal: true},
		{expression: "-1", literal: true},
		{expression: "iota"},
		{expression: "baseVersion"},
		{expression: "\u03c0"},
		{expression: "uint32(1)"},
	} {
		t.Run(test.expression, func(t *testing.T) {
			got := markers([]byte("package p\nconst snapshotVersion = " + test.expression))["snapshotVersion"]
			if got.Literal != test.literal {
				t.Fatalf("literal = %v, want %v", got.Literal, test.literal)
			}
		})
	}
}

func TestMarkersUseOnlyRealPackageDeclarations(t *testing.T) {
	for _, test := range []struct {
		name   string
		source string
		count  int
	}{
		{name: "standalone", source: "package p\nconst snapshotVersion = 1", count: 1},
		{name: "group", source: "package p\nconst (\n snapshotVersion = 1\n)", count: 1},
		{name: "multiple names", source: "package p\nconst snapshotVersion, x = 2, 0", count: 1},
		{name: "raw string", source: "package p\nconst s = `\nconst (\n SnapshotVersion = 1\n)\n`", count: 0},
		{name: "function local", source: "package p\nfunc f() { const SnapshotVersion = 1 }", count: 0},
		{name: "comment", source: "package p\n/* const SnapshotVersion = 1 */", count: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := markers([]byte(test.source))
			if len(got) != test.count {
				t.Fatalf("expected %d declarations, got %+v", test.count, got)
			}
		})
	}
}
