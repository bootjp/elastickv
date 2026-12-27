package migrationwire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestPreparedBracketResume(t *testing.T) {
	fixture := targetStream(t, "protected-transfer")
	dir := t.TempDir()
	open := func() targetStore {
		db, err := store.NewPebbleStore(dir)
		require.NoError(t, err)
		st, ok := db.(targetStore)
		require.True(t, ok)
		return st
	}
	st := open()
	defer func() { require.NoError(t, st.Close()) }()
	prepared := kv.PreparedBracket{Group: 3, Header: fixture.header, SealDigest: sha256.Sum256(fixture.seal), Authority: fixture.authority, Capacity: store.GenerationCapacity{Rows: 1, Bytes: 1024}}
	var header pb.MigrationV4AuthenticatedHeader
	var page pb.MigrationV4Page
	var seal pb.MigrationV4Seal
	require.NoError(t, pb.UnmarshalMigrationV4(fixture.header, &header))
	require.NoError(t, pb.UnmarshalMigrationV4(fixture.page, &page))
	require.NoError(t, pb.UnmarshalMigrationV4(fixture.seal, &seal))
	apply := func(index uint64, op proto.Message) (proto.Message, error) {
		var ack proto.Message
		err := st.ApplyRaftEntry(t.Context(), index, func(ctx context.Context) error {
			var err error
			ack, err = prepared.Stage(ctx, st, op)
			return err
		})
		return ack, err
	}
	_, err := prepared.Stage(t.Context(), st, &header)
	require.ErrorIs(t, err, store.ErrRaftControlScopeRequired)
	_, err = apply(1, &page)
	require.Error(t, err)
	prepared.Capacity.Bytes = 1 << 40
	_, err = apply(1, &header)
	require.ErrorIs(t, err, store.ErrInvalidExportBudget)
	prepared.Capacity.Bytes = 1024
	_, err = apply(1, &page)
	require.Error(t, err)
	_, err = apply(1, &header)
	require.NoError(t, err)
	_, err = apply(2, &seal)
	require.Error(t, err)
	first, err := apply(2, &page)
	require.NoError(t, err)
	require.NoError(t, st.Close())
	st = open()
	_, err = apply(3, &header)
	require.NoError(t, err)
	prepared.Capacity.Rows++
	_, err = apply(4, &header)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	_, err = apply(4, &page)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	_, err = apply(4, &seal)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	prepared.Capacity.Rows--
	replay, err := apply(4, &page)
	require.NoError(t, err)
	require.True(t, proto.Equal(first, replay))
	changed := proto.CloneOf(&header)
	changed.AuthorityProof = bytes.Repeat([]byte{1}, 8)
	_, err = apply(5, changed)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	prepared.SealDigest[0]++
	_, err = apply(5, &seal)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	prepared.SealDigest[0]--
	_, err = apply(5, &seal)
	require.NoError(t, err)
	_, err = apply(6, &seal)
	require.NoError(t, err)
	_, err = st.GetAt(t.Context(), []byte("b"), 9)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	b := store.GenerationBinding{Group: 3, Header: prepared.Header, HeaderDigest: fixture.digest, SealDigest: prepared.SealDigest, Capacity: prepared.Capacity, Authority: prepared.Authority}
	ctx := t.Context()
	key := []byte("b")
	_, err = b.GetAt(ctx, st, key, 9)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	state := readerOwner("protected-transfer", 11)
	b.RouteID, b.Floor = state.RouteID, state.MinWriteTSExclusive
	writer, ok := st.(store.MigrationOwnershipStore)
	require.True(t, ok)
	require.NoError(t, writer.ClearMigrationStateWithOwnership(ctx, state, 7))
	require.NoError(t, st.Close())
	st = open()
	stale := b
	stale.Floor--
	_, err = stale.GetAt(ctx, st, key, 9)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	warmBytes := checkGenerationReadBudget(t, st, b)
	require.NoError(t, st.Close())
	st = open()
	checkColdGenerationBudget(t, st, b, warmBytes)
	record, err := b.GetAt(ctx, st, key, 9)
	require.NoError(t, err)
	require.Equal(t, "value", string(record.Value))
	rows, err := b.ScanAt(ctx, st, key, []byte("c"), 1, 9, true)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, record.Value, rows[0].Value)
	progress, ok := st.(interface{ LastAppliedIndex() (uint64, bool, error) })
	require.True(t, ok)
	idx, known, err := progress.LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, known)
	require.Equal(t, uint64(7), idx)
	checkSnapshotIsolation(t, st, b)
	state.JobID++
	state.CatalogVersion++
	state.Role = store.MigrationNonOwner
	state.OwnerGroupID = 2
	writer, ok = st.(store.MigrationOwnershipStore)
	require.True(t, ok)
	require.NoError(t, writer.ClearMigrationStateWithOwnership(ctx, state, 8))
	_, err = b.GetAt(ctx, st, key, 9)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
}

func checkColdGenerationBudget(t *testing.T, st targetStore, b store.GenerationBinding, warmBytes int) {
	t.Helper()
	key := []byte("b")
	// A stale binding opens the same metadata but stops immediately before
	// seal and row verification. Use that cost to prove that we get farther.
	stale := b
	stale.Floor--
	ctx := store.WithReadByteBudget(t.Context(), warmBytes)
	_, err := stale.GetAt(ctx, st, key, 9)
	require.ErrorIs(t, err, store.ErrMigrationOwnership)
	afterOpen := store.ReadBudgetFromContext(ctx).Remaining()
	for range 2 {
		// The second attempt would fit if the first one cached an incomplete
		// verification. Both must stop during cold verification.
		ctx = store.WithReadByteBudget(t.Context(), warmBytes)
		_, err = b.GetAt(ctx, st, key, 9)
		require.ErrorIs(t, err, store.ErrReadBudgetExceeded)
		require.Less(t, store.ReadBudgetFromContext(ctx).Remaining(), afterOpen)
	}
}

func checkGenerationReadBudget(t *testing.T, st targetStore, b store.GenerationBinding) int {
	t.Helper()
	key := []byte("b")
	point := func(ctx context.Context) error {
		_, err := b.GetAt(ctx, st, key, 9)
		return err
	}
	scan := func(ctx context.Context) error {
		_, err := b.ScanAt(ctx, st, key, []byte("c"), 1, 9, false)
		return err
	}
	reads := []func(context.Context) error{point, scan}
	for _, read := range reads {
		require.ErrorIs(t, read(store.WithReadByteBudget(t.Context(), 1)), store.ErrReadBudgetExceeded)
	}
	require.NoError(t, point(t.Context()))
	var warmBytes int
	for i, read := range reads {
		const allowance = 1 << 20
		ctx := store.WithReadByteBudget(t.Context(), allowance)
		require.NoError(t, read(ctx))
		used := allowance - store.ReadBudgetFromContext(ctx).Remaining()
		require.Positive(t, used)
		require.ErrorIs(t, read(store.WithReadByteBudget(t.Context(), used-1)), store.ErrReadBudgetExceeded)
		// A local limit must not evict verification and force a cold
		// recheck, which cannot fit in the measured warm allowance.
		require.NoError(t, read(store.WithReadByteBudget(t.Context(), used)))
		require.NoError(t, read(t.Context()))
		if i == 0 {
			warmBytes = used
		}
	}
	return warmBytes
}

func checkSnapshotIsolation(t *testing.T, st targetStore, b store.GenerationBinding) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	key := []byte("b")
	pinned := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		select {
		case <-ctx.Done():
			done <- ctx.Err()
		case <-pinned:
			done <- st.PutAt(ctx, key, []byte("after"), 12, 0)
		}
	}()
	during := b
	during.Authority.VerifyHeader = func(h *v4.AuthenticatedHeader) error {
		close(pinned)
		select {
		case err := <-done:
			if err != nil {
				return err
			}
			return b.Authority.VerifyHeader(h)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	before, err := during.GetAt(ctx, st, key, 12)
	require.NoError(t, err)
	require.Equal(t, "value", string(before.Value))
	after, err := b.GetAt(ctx, st, key, 12)
	require.NoError(t, err)
	require.Equal(t, "after", string(after.Value))
}
