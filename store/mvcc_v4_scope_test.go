package store

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestV4IndexedEntryScopes(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		change func(*memoryRaftEntry, *raftEntryScope)
	}{
		{"active", nil},
		{"closed", func(m *memoryRaftEntry, p *raftEntryScope) { m.closed, p.closed = true, true }},
		{"failed", func(m *memoryRaftEntry, p *raftEntryScope) {
			m.failed, p.failed = ErrMigrationOwnership, ErrMigrationOwnership
		}},
		{"control only", func(m *memoryRaftEntry, p *raftEntryScope) { m.controlOnly, p.controlOnly = true, true }},
		{"zero index", func(m *memoryRaftEntry, p *raftEntryScope) { m.index, p.appliedIndex = 0, 0 }},
		{"foreign owner", func(m *memoryRaftEntry, p *raftEntryScope) { m.owner, p.store = &mvccStore{}, &pebbleStore{} }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			memory, pebble := &mvccStore{}, &pebbleStore{}
			m := &memoryRaftEntry{owner: memory, index: 23}
			p := &raftEntryScope{store: pebble, appliedIndex: 23}
			ctx := context.WithValue(t.Context(), memoryEntryKey{}, m)
			ctx = context.WithValue(ctx, raftEntryScopeKey{}, p)
			if tt.change != nil {
				tt.change(m, p)
			}
			active := tt.change == nil
			checkV4ScopeAccess(t, ctx, memory, active, nil)
			if active {
				checkV4ScopeAccess(t, ctx, pebble, true, p)
			} else {
				checkV4ScopeAccess(t, ctx, pebble, false, nil)
			}
		})
	}
}

func TestV4ScopeRequiresContextAndKnownStore(t *testing.T) {
	t.Parallel()
	st := &pebbleStore{}
	ctx := context.WithValue(t.Context(), raftEntryScopeKey{}, &raftEntryScope{store: st, appliedIndex: 1})
	checkV4ScopeAccess(t, t.Context(), st, false, nil)
	checkV4ScopeAccess(t, t.Context(), &mvccStore{}, false, nil)
	checkV4ScopeAccess(t, ctx, struct{ RaftControlMetadataStore }{st}, false, nil)
	checkV4ScopeAccess(t, ctx, nil, false, nil)
}

func checkV4ScopeAccess(t *testing.T, ctx context.Context, st RaftControlMetadataStore, active bool, want *raftEntryScope) {
	t.Helper()
	// With no codec, only an active entry reaches the ownership check.
	_, err := OpenMigrationV4Transfer(ctx, st, 1, nil, MigrationV4PageLimits{}, MigrationV4TransferAuthority{})
	if active {
		require.ErrorIs(t, err, ErrMigrationOwnership)
	} else {
		require.ErrorIs(t, err, ErrRaftControlScopeRequired)
	}

	bound, err := BindGenerationConflicts(ctx, st, nil)
	if want == nil {
		require.ErrorIs(t, err, ErrRaftControlScopeRequired)
		require.Nil(t, bound)
		return
	}
	require.NoError(t, err)
	set, ok := bound.Value(generationConflictKey{}).(generationConflictReaders)
	require.True(t, ok)
	require.Same(t, want, set.scope)
}
