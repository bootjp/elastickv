package store

import (
	"bytes"
	"iter"

	"github.com/RaduBerinde/btreemap"
)

type versionTree struct {
	*btreemap.BTreeMap[[]byte, []VersionedValue]
}

type versionEntries = iter.Seq2[[]byte, []VersionedValue]

func newVersionTree() *versionTree {
	const degree = 32
	return &versionTree{btreemap.New[[]byte, []VersionedValue](degree, bytes.Compare)}
}

// Consumers hold the store lock for the entire traversal. Keys and versions
// are borrowed and must be cloned before returning them to the caller.
func (t *versionTree) forward(start []byte) versionEntries {
	return t.Ascend(btreemap.GE(start), btreemap.Max[[]byte]())
}

func (t *versionTree) reverse(end []byte) versionEntries {
	upper := btreemap.Max[[]byte]()
	if end != nil {
		upper = btreemap.LT(end)
	}
	return t.Descend(upper, btreemap.Min[[]byte]())
}
