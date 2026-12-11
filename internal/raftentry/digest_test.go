package raftentry_test

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftentry"
)

func TestDigestMatchesAppliedEntry(t *testing.T) {
	for _, entryType := range []int32{0, 1, -1} {
		for _, payload := range [][]byte{nil, []byte("activation\x00command")} {
			applied := raftengine.NewAppliedEntryIdentity(11, 7, entryType, payload)
			if got := raftentry.Digest(entryType, payload); got != applied.Digest {
				t.Fatalf("type %d payload %q: digest %x, applied digest %x", entryType, payload, got, applied.Digest)
			}
		}
	}
}
