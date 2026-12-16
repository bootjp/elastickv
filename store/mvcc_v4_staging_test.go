package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/encryptiontest"
	"github.com/bootjp/elastickv/kv/migrationwire"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

var testV4Codec = migrationwire.Codec{}

func newV4Staging(raw []byte, verify func(*v4.AuthenticatedHeader) error) (*v4Staging, error) {
	return openV4TransferStaging(testV4Codec, raw, verify, nil)
}

func v4Wire(t *testing.T, value any) []byte {
	t.Helper()
	var m proto.Message
	switch v := value.(type) {
	case *v4.AuthenticatedHeader:
		m = migrationwire.WireAuthenticatedHeader(v)
	case *v4.Page:
		m = migrationwire.WirePage(v)
	case *v4.Events:
		m = migrationwire.WireEvents(v)
	case *v4.Seal:
		m = migrationwire.WireSeal(v)
	default:
		t.Fatalf("unexpected migration fixture %T", v)
	}
	b, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
	require.NoError(t, err)
	return b
}

func verifyV4Fixture(h *v4.AuthenticatedHeader) error {
	switch string(h.AuthorityProof) {
	case "fixture", "fresh":
		return nil
	}
	return ErrMigrationOwnership
}

func v4StageFixture(t *testing.T, h *v4.JobHeader) (*v4Staging, []byte) {
	t.Helper()
	h.SourceGroupID = 3
	h.TargetGroupID = 4
	h.SourceLineage = []byte("source")
	h.TargetLineage = []byte("target")
	h.SourceConfigurationIndex = 11
	h.TargetConfigurationIndex = 12
	h.SourceHoldID = []byte("hold1")
	h.TargetHoldID = []byte("hold2")
	raw := v4Wire(t, &v4.AuthenticatedHeader{Header: h, AuthorityProof: []byte("fixture")})
	s, err := newV4Staging(raw, verifyV4Fixture)
	require.NoError(t, err)
	return s, raw
}

func v4SourceSeal(t *testing.T, s *v4Staging, source projectionTestStore, limits v4ProjectionLimits) (*v4.Seal, error) {
	t.Helper()
	var seal *v4.Seal
	err := raftEntryApplier(t, source).ApplyRaftEntry(t.Context(), 1, func(tx context.Context) error {
		var err error
		seal, err = s.sourceSeal(tx, source, limits)
		return err
	})
	return seal, err
}

func TestV4PrivateGeneration(t *testing.T) {
	for _, format := range []string{"memory", "v1", "v2"} {
		t.Run(format, func(t *testing.T) {
			newStore := func() projectionTestStore {
				switch format {
				case "v1":
					return openTestMemComparableStore(t, pebbleLegacyKeys)
				case "v2":
					return openTestMemComparableStore(t, pebbleMemComparableKeys)
				default:
					return newMVCCStore()
				}
			}
			src, dst := newStore(), newStore()
			ctx := t.Context()
			key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
			route := ExtractListUserKey(key)
			stale := LegacyListMetaDeltaKey([]byte("y"), 20, 0)
			require.NoError(t, dst.PutAt(ctx, stale, []byte("prior owner"), 8, 0))
			require.NoError(t, src.PutAt(ctx, key, []byte("surplus"), 2, 0))
			require.NoError(t, src.PutAt(ctx, key, []byte("base"), 10, 0))
			require.NoError(t, src.PutAt(ctx, key, MarshalListMetaDelta(ListMetaDelta{LenDelta: 1}), 20, 0))
			require.NoError(t, src.PutAt(ctx, key, []byte{}, 30, 35))
			require.NoError(t, src.DeleteAt(ctx, key, 40))
			h := projectionHeader("d", "m", 12, 50)
			h.JobID, h.OwnershipGeneration = 1, "second"
			s, _ := v4StageFixture(t, h)
			limits := v4ProjectionLimits{1, 1, 1024, 2048}
			events, pages := projectionPages(t, src, h, limits)
			seal, err := v4SourceSeal(t, s, src, limits)
			require.NoError(t, err)
			sealWire := v4Wire(t, seal)
			index := uint64(0)
			apply := func(fn func(context.Context, RaftControlMetadataStore) error) error {
				index++
				return raftEntryApplier(t, dst).ApplyRaftEntry(ctx, index, func(tx context.Context) error { return fn(tx, raftMetadata(t, dst)) })
			}
			page := func(raw []byte) error {
				return apply(func(tx context.Context, st RaftControlMetadataStore) error {
					digest := sha256.Sum256(raw)
					ack, err := s.stagePage(tx, st, raw, digest)
					if err != nil {
						return err
					}
					var staged v4.Page
					require.NoError(t, testV4Codec.DecodePage(raw, &staged))
					require.Equal(t, staged.Sequence, ack.Sequence)
					require.Equal(t, s.headerDigest[:], ack.HeaderDigest)
					require.Equal(t, digest[:], ack.PageDigest)
					return nil
				})
			}
			restore := func() {
				snapshot, err := dst.Snapshot()
				require.NoError(t, err)
				var payload bytes.Buffer
				_, err = snapshot.WriteTo(&payload)
				require.NoError(t, err)
				require.NoError(t, snapshot.Close())
				dst = newStore()
				require.NoError(t, dst.Restore(&payload))
			}
			require.Error(t, page(pages[1]))
			require.NoError(t, page(pages[0]))
			restore()
			require.Error(t, apply(func(tx context.Context, st RaftControlMetadataStore) error {
				_, err := s.openPrivateView(tx, st)
				return err
			}))
			require.NoError(t, page(pages[0]))
			var conflict v4.Page
			require.NoError(t, testV4Codec.DecodePage(pages[0], &conflict))
			conflict.OrderedEvents.Events = nil
			empty := sha256.Sum256(nil)
			conflict.EventDigest = empty[:]
			require.Error(t, page(v4Wire(t, &conflict)))
			for _, raw := range pages[1:] {
				require.NoError(t, page(raw))
			}
			bad := seal.Clone()
			bad.EventCount++
			require.Error(t, apply(func(tx context.Context, st RaftControlMetadataStore) error {
				return s.stageSeal(tx, st, v4Wire(t, bad))
			}))
			for range 2 {
				require.NoError(t, apply(func(tx context.Context, st RaftControlMetadataStore) error { return s.stageSeal(tx, st, sealWire) }))
			}
			require.NoError(t, dst.Compact(ctx, 15))
			restore()
			require.NoError(t, apply(func(tx context.Context, st RaftControlMetadataStore) error {
				v, err := s.openPrivateView(tx, st)
				require.NoError(t, err)
				checkV4PrivateReads(t, v, route, key)
				_, err = v.get(nil, key, 15)
				require.ErrorIs(t, err, ErrMigrationOwnership)
				_, err = v.get(ExtractListUserKey(stale), stale, 15)
				require.ErrorIs(t, err, ErrKeyNotFound)
				for _, probe := range []struct {
					ts     uint64
					exists bool
				}{{15, false}, {20, false}, {30, true}, {35, false}, {40, true}} {
					ok, err := v.committedAt(route, key, probe.ts)
					require.NoError(t, err)
					require.Equal(t, probe.exists, ok)
				}
				head, err := v.latestRecord(route, key)
				require.NoError(t, err)
				require.True(t, head.Tombstone)
				require.Equal(t, uint64(40), head.TS)
				return checkV4NextGeneration(t, tx, v, h, limits, events, newStore, route, key)
			}))
		})
	}
}

// A returning owner must eventually re-export VALUE@40 (or DELETE@40),
// ABSENT@20 and the floor anchor VALUE@10 at C2=50. The same-cut replay in
// TestV4PrivateGeneration cannot exercise a write by the second owner.
func TestV4MoveBackBeforeOwnershipPublication(t *testing.T) {
	ctx := t.Context()
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	route := ExtractListUserKey(key)
	src := newMVCCStore()
	require.NoError(t, src.PutAt(ctx, key, []byte("base"), 10, 0))
	require.NoError(t, src.PutAt(ctx, key, MarshalListMetaDelta(ListMetaDelta{LenDelta: 1}), 20, 0))
	h := projectionHeader("d", "m", 12, 30)
	h.JobID, h.OwnershipGeneration = 1, "second"
	second, _ := v4StageFixture(t, h)
	limits := v4ProjectionLimits{ScanRows: 1, Rows: 1, KeyBytes: 1024, Bytes: 2048}
	events, pages := projectionPages(t, src, h, limits)
	require.Len(t, events, 2)
	require.Equal(t, v4Absent, events[0].Kind)
	require.Equal(t, uint64(20), events[0].OriginalTS)
	seal, err := v4SourceSeal(t, second, src, limits)
	require.NoError(t, err)
	sealWire := v4Wire(t, seal)

	h3 := h.Clone()
	h3.JobID, h3.OwnershipGeneration, h3.FencedCut = 2, "third", 50
	third, _ := v4StageFixture(t, h3)
	for _, tc := range []struct {
		name string
		keys pebbleKeyFormat
	}{{"v1", pebbleLegacyKeys}, {"v2", pebbleMemComparableKeys}} {
		t.Run(tc.name, func(t *testing.T) {
			dst := openTestMemComparableStore(t, tc.keys)
			require.NoError(t, dst.PutAt(ctx, key, []byte("prior owner"), 8, 0))
			require.NoError(t, dst.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
				for _, raw := range pages {
					if _, err := second.stagePage(tx, dst, raw, sha256.Sum256(raw)); err != nil {
						return err
					}
				}
				return second.stageSeal(tx, dst, sealWire)
			}))
			public, err := dst.GetAt(ctx, key, 20)
			require.NoError(t, err)
			require.Equal(t, []byte("prior owner"), public)
			require.NoError(t, dst.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
				view, err := second.openPrivateView(tx, dst)
				require.NoError(t, err)
				before, err := view.get(route, key, 19)
				require.NoError(t, err)
				require.Equal(t, VersionedValue{TS: 10, Value: []byte("base")}, before)
				for _, ts := range []uint64{20, h.FencedCut} {
					_, err := view.get(route, key, ts)
					require.ErrorIs(t, err, ErrKeyNotFound)
					require.NoError(t, view.scan(route, key, PrefixScanEnd(key), ts, false, false, func([]byte, VersionedValue) error {
						return errors.New("scan resurrected masked key")
					}))
					hasVersion, err := view.committedAt(route, key, ts)
					require.NoError(t, err)
					require.False(t, hasVersion)
				}
				_, err = view.latestRecord(route, key)
				require.ErrorIs(t, err, ErrKeyNotFound)
				page, err := third.page(tx, view, 1, nil, limits)
				require.ErrorIs(t, err, ErrMigrationOwnership)
				require.Nil(t, page)
				seal, err := third.sourceSeal(tx, view, limits)
				require.ErrorIs(t, err, ErrMigrationOwnership)
				require.Nil(t, seal)
				return nil
			}))
		})
	}

}

func TestV4EmptyBracketRequiresSeal(t *testing.T) {
	st := newMVCCStore()
	h := projectionHeader("d", "m", 10, 30)
	h.JobID, h.OwnershipGeneration = 1, "empty"
	s, _ := v4StageFixture(t, h)
	_, pages := projectionPages(t, st, h, v4ProjectionLimits{1, 1, 1024, 2048})
	require.Len(t, pages, 1)
	digest := sha256.Sum256(nil)
	raw := v4Wire(t, &v4.Seal{HeaderDigest: s.headerDigest[:], TerminalSequence: 1, RangeEnd: s.end, StreamDigest: digest[:]})
	oldHeader := h.Clone()
	oldHeader.JobID, oldHeader.OwnershipGeneration = 2, "prior"
	old, _ := v4StageFixture(t, oldHeader)
	prior := newMVCCStore()
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	require.NoError(t, prior.PutAt(t.Context(), key, []byte("prior"), 10, 0))
	limits := v4ProjectionLimits{1, 1, 512, 1024}
	_, oldPages := projectionPages(t, prior, oldHeader, limits)
	oldSeal, err := v4SourceSeal(t, old, prior, limits)
	require.NoError(t, err)
	require.NoError(t, st.ApplyRaftEntry(t.Context(), 1, func(tx context.Context) error {
		for _, b := range oldPages {
			_, err := old.stagePage(tx, st, b, sha256.Sum256(b))
			require.NoError(t, err)
		}
		require.NoError(t, old.stageSeal(tx, st, v4Wire(t, oldSeal)))
		view, err := old.openPrivateView(tx, st)
		require.NoError(t, err)
		row, err := view.get(ExtractListUserKey(key), key, 20)
		require.NoError(t, err)
		require.Equal(t, []byte("prior"), row.Value)
		require.Error(t, s.stageSeal(tx, st, raw))
		_, err = s.stagePage(tx, st, pages[0], sha256.Sum256(pages[0]))
		require.NoError(t, err)
		_, err = s.openPrivateView(tx, st)
		require.Error(t, err)
		require.NoError(t, s.stageSeal(tx, st, raw))
		view, err = s.openPrivateView(tx, st)
		require.NoError(t, err)
		_, err = view.get(ExtractListUserKey(key), key, 20)
		require.ErrorIs(t, err, ErrKeyNotFound)
		return nil
	}))
}

func TestV4EncryptedRestartAndScanOrder(t *testing.T) {
	ctx := t.Context()
	source := newMVCCStore()
	route := []byte("x")
	delta := MarshalListMetaDelta(ListMetaDelta{LenDelta: 7})
	var keys [][]byte
	for i := uint64(1); i <= 3; i++ {
		key := LegacyListMetaDeltaKey(route, i, 0)
		keys = append(keys, key)
		require.NoError(t, source.PutAt(ctx, key, delta, 10, 0))
		require.NoError(t, source.PutAt(ctx, key, []byte("mask"), 25, 0))
	}
	h := projectionHeader("w", "z", 8, 30)
	h.OwnershipGeneration, h.JobID = "return", 2
	s, _ := v4StageFixture(t, h)
	limits := v4ProjectionLimits{1, 1, 512, 1024}
	_, pages := projectionPages(t, source, h, limits)
	seal, err := v4SourceSeal(t, s, source, limits)
	require.NoError(t, err)
	for name, format := range map[string]pebbleKeyFormat{"v1": pebbleLegacyKeys, "v2": pebbleMemComparableKeys} {
		t.Run(name, func(t *testing.T) {
			cipher := encryptiontest.NewCipher(t, 1)
			var generation uint16
			dir := filepath.Join(t.TempDir(), "encrypted")
			if format == pebbleMemComparableKeys {
				require.NoError(t, writeSnapshotCandidate(dir, format, false, format.initializeEmptySnapshotDB))
			}
			open := func() *pebbleStore {
				generation++
				st, err := newPebbleStoreInFormat(dir, format,
					WithEncryption(cipher, encryption.NewDeterministicNonceFactory(1, generation), func() (uint32, bool) { return 1, true }),
					WithMVCCResealEpochProvider(func(context.Context, MVCCActivation, encryption.MVCCResealPurpose) (*encryption.MVCCResealReservation, error) {
						return nil, errors.New("unexpected reseal during staging")
					}))
				require.NoError(t, err)
				return st
			}
			target := open()
			defer func() { require.NoError(t, target.Close()) }()
			s := s
			reopen := func() {
				require.NoError(t, target.Close())
				target = open()
				header, err := target.ReadRaftControlMetadata(ctx, s.key('h', 0))
				require.NoError(t, err)
				s, err = newV4Staging(header, verifyV4Fixture)
				require.NoError(t, err)
			}
			index := uint64(0)
			applyPage := func(raw []byte) {
				index++
				require.NoError(t, target.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
					_, err := s.stagePage(tx, target, raw, sha256.Sum256(raw))
					return err
				}))
			}
			for i, raw := range pages {
				if i == 1 {
					reopen()
					actual, ok := raftEntryAppliedIndex(t, target)
					require.True(t, ok)
					require.Equal(t, index, actual)
					applyPage(pages[0])
				}
				applyPage(raw)
			}
			index++
			require.NoError(t, raftEntryApplier(t, target).ApplyRaftEntry(ctx, index, func(tx context.Context) error { return s.stageSeal(tx, raftMetadata(t, target), v4Wire(t, seal)) }))
			reopen()
			actual, ok := raftEntryAppliedIndex(t, target)
			require.True(t, ok)
			require.Equal(t, index, actual)
			require.NoError(t, raftEntryApplier(t, target).ApplyRaftEntry(ctx, index+1, func(tx context.Context) error {
				st := raftMetadata(t, target)
				v, err := s.openPrivateView(tx, st)
				require.NoError(t, err)
				for _, reverse := range []bool{false, true} {
					var got [][]byte
					require.NoError(t, v.scan(route, nil, nil, 15, reverse, false, func(key []byte, row VersionedValue) error {
						got = append(got, key)
						require.Equal(t, delta, row.Value)
						return nil
					}))
					want := keys
					if reverse {
						want = [][]byte{keys[2], keys[1], keys[0]}
					}
					require.Equal(t, want, got)
				}
				_, err = v.latestRecord(route, keys[0])
				require.ErrorIs(t, err, ErrKeyNotFound)
				// Simulate a missing page below the typed metadata guard.
				physical, err := raftControlKey(s.key('p', 1))
				require.NoError(t, err)
				require.NoError(t, target.raftEntryScopeFrom(tx).writeControlMetadata(physical, nil, true))
				_, err = s.openPrivateView(tx, st)
				require.Error(t, err)
				return nil
			}))
		})
	}
}

func TestV4RejectBrokenChainAndOmittedMask(t *testing.T) {
	source, target := newMVCCStore(), newMVCCStore()
	ctx := t.Context()
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	require.NoError(t, source.PutAt(ctx, key, []byte("base"), 10, 0))
	require.NoError(t, source.PutAt(ctx, key, MarshalListMetaDelta(ListMetaDelta{LenDelta: 1}), 20, 0))
	require.NoError(t, source.PutAt(ctx, key, []byte("latest"), 30, 0))
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = 1, "incoming"
	s, _ := v4StageFixture(t, h)
	limits := v4ProjectionLimits{1, 1, 512, 1024}
	_, pages := projectionPages(t, source, h, limits)
	seal, err := v4SourceSeal(t, s, source, limits)
	require.NoError(t, err)
	require.Len(t, pages, 4)
	index := uint64(0)
	stage := func(raw []byte, digest [32]byte) error {
		index++
		return target.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
			_, err := s.stagePage(tx, target, raw, digest)
			return err
		})
	}
	require.Error(t, stage(pages[1], sha256.Sum256(pages[1]))) // skipped first event
	require.NoError(t, stage(pages[0], sha256.Sum256(pages[0])))
	p := new(v4.Page)
	require.NoError(t, testV4Codec.DecodePage(pages[1], p))
	p.PriorCursor.OriginalTS--
	bad := v4Wire(t, p)
	require.Error(t, stage(bad, sha256.Sum256(bad)))
	require.NoError(t, testV4Codec.DecodePage(pages[1], p))
	require.Equal(t, v4Absent, p.OrderedEvents.Events[0].Kind)
	p.OrderedEvents.Events = nil
	digest := sha256.Sum256(nil)
	p.EventDigest = digest[:]
	bad = v4Wire(t, p)
	require.Error(t, stage(bad, sha256.Sum256(pages[1])))
	// An owned absence cannot be reclassified as a skipped position.
	require.ErrorIs(t, stage(bad, sha256.Sum256(bad)), errV4Stream)

	// Even a self-consistent page that passes the scan charge must match
	// the independent source seal before a private reader can open it.
	require.NoError(t, testV4Codec.DecodePage(pages[1], p))
	p.OrderedEvents.Events[0].Kind = v4Delete
	digest = sha256.Sum256(v4Wire(t, p.OrderedEvents))
	p.EventDigest = digest[:]
	bad = v4Wire(t, p)
	require.NoError(t, stage(bad, sha256.Sum256(bad)))
	for _, raw := range pages[2:] {
		require.NoError(t, stage(raw, sha256.Sum256(raw)))
	}
	require.Error(t, target.ApplyRaftEntry(ctx, index+1, func(tx context.Context) error { return s.stageSeal(tx, target, v4Wire(t, seal)) }))
	require.Error(t, target.ApplyRaftEntry(ctx, index+2, func(tx context.Context) error { _, err := s.openPrivateView(tx, target); return err }))
}

func TestV4SourceSealReadsIndexedWrites(t *testing.T) {
	ctx := t.Context()
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = 7, "held"
	s, _ := v4StageFixture(t, h)
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	limits := v4ProjectionLimits{1, 1, 512, 1024}
	var reference []byte
	for _, source := range []projectionTestStore{newMVCCStore(), openTestMemComparableStore(t, pebbleLegacyKeys), openTestMemComparableStore(t, pebbleMemComparableKeys)} {
		_, err := s.sourceSeal(ctx, source, limits)
		require.ErrorIs(t, err, ErrRaftControlScopeRequired)
		require.NoError(t, raftEntryApplier(t, source).ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
			writer, ok := source.(interface {
				ApplyMutationsRaftAt(context.Context, []*KVPairMutation, [][]byte, uint64, uint64, uint64) error
			})
			require.True(t, ok)
			require.NoError(t, writer.ApplyMutationsRaftAt(tx, []*KVPairMutation{{Op: OpTypePut, Key: key, Value: []byte("held")}}, nil, 0, 10, 1))
			seal, err := s.sourceSeal(tx, source, limits)
			require.NoError(t, err)
			require.EqualValues(t, 1, seal.EventCount)
			raw := v4Wire(t, seal)
			if reference == nil {
				reference = raw
			}
			require.Equal(t, reference, raw)
			return nil
		}))
	}
}

func TestV4IndexedReplayRollbackAndProofRefresh(t *testing.T) {
	ctx := t.Context()
	src := newMVCCStore()
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = 7, "held"
	original, header := v4StageFixture(t, h)
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	route := ExtractListUserKey(key)
	require.NoError(t, src.PutAt(ctx, key, []byte("held"), 10, 0))
	limits := v4ProjectionLimits{1, 1, 512, 1024}
	_, pages := projectionPages(t, src, h, limits)
	require.Len(t, pages, 2)
	raw := pages[0]
	sum := sha256.Sum256(raw)
	seal, err := v4SourceSeal(t, original, src, limits)
	require.NoError(t, err)
	wire := v4Wire(t, seal)
	refreshed, err := newV4Staging(v4Wire(t, &v4.AuthenticatedHeader{Header: h, AuthorityProof: []byte("fresh")}), verifyV4Fixture)
	require.NoError(t, err)
	other := h.Clone()
	other.SourceHoldID = []byte("different")
	swapped, err := newV4Staging(v4Wire(t, &v4.AuthenticatedHeader{Header: other, AuthorityProof: []byte("fresh")}), verifyV4Fixture)
	require.NoError(t, err)
	_, changedPages := projectionPages(t, src, other, limits)
	for _, dst := range []projectionTestStore{newMVCCStore(), openTestMemComparableStore(t, pebbleLegacyKeys), openTestMemComparableStore(t, pebbleMemComparableKeys)} {
		st := raftMetadata(t, dst)
		apply := func(i uint64, fn func(context.Context) error) error {
			return raftEntryApplier(t, dst).ApplyRaftEntry(ctx, i, fn)
		}
		var escaped *v4PrivateView
		abort := errors.New("abort entry")
		require.ErrorIs(t, apply(1, func(tx context.Context) error {
			_, err := original.stagePage(tx, st, raw, sum)
			require.NoError(t, err)
			_, err = original.stagePage(tx, st, pages[1], sha256.Sum256(pages[1]))
			require.NoError(t, err)
			require.NoError(t, original.stageSeal(tx, st, wire))
			escaped, err = original.openPrivateView(tx, st)
			require.NoError(t, err)
			return abort
		}), abort)
		for _, key := range [][]byte{original.key('h', 0), original.key('l', 0), []byte(v4ControlBudgetKey), original.key('n', 0), original.key('p', 1), original.key('p', 2), original.directoryKey(1), original.key('s', 0)} {
			_, err := st.ReadRaftControlMetadata(ctx, key)
			require.ErrorIs(t, err, ErrKeyNotFound)
		}
		checkIndex := func(want uint64) {
			if m, ok := dst.(*mvccStore); ok {
				require.Equal(t, want, m.controlAppliedIndex)
				return
			}
			got, ok := raftEntryAppliedIndex(t, dst)
			require.Equal(t, want != 0, ok)
			require.Equal(t, want, got)
		}
		checkIndex(0)
		checkExpired := func() {
			_, err := escaped.get(route, key, 20)
			require.ErrorIs(t, err, ErrRaftControlScopeRequired)
			require.ErrorIs(t, escaped.scan(route, nil, nil, 20, false, false, nil), ErrRaftControlScopeRequired)
			_, err = escaped.page(ctx, escaped, 1, nil, limits)
			require.ErrorIs(t, err, ErrRaftControlScopeRequired)
		}
		checkExpired()
		stage := func(owner *v4Staging, raw []byte) func(context.Context) error {
			return func(tx context.Context) error { _, err := owner.stagePage(tx, st, raw, sha256.Sum256(raw)); return err }
		}
		steps := []func(context.Context) error{
			stage(original, raw),
			stage(swapped, changedPages[0]),
			stage(refreshed, raw),
			stage(refreshed, pages[1]),
			func(tx context.Context) error { return refreshed.stageSeal(tx, st, wire) },
		}
		for step, fn := range steps {
			i := uint64(step + 1)
			err := apply(i, fn)
			if i == 2 {
				require.ErrorIs(t, err, errV4Stream)
				checkIndex(1)
			} else {
				require.NoError(t, err)
				checkIndex(i)
			}
			retained, err := st.ReadRaftControlMetadata(ctx, original.key('h', 0))
			require.NoError(t, err)
			require.Equal(t, header, retained)
			require.NoError(t, apply(i+1, func(tx context.Context) error {
				checkV4ReplayProgress(t, tx, st, refreshed, i, key)
				v, err := refreshed.openPrivateView(tx, st)
				if i < 5 {
					require.ErrorIs(t, err, ErrKeyNotFound)
					return nil
				}
				require.NoError(t, err)
				escaped = v
				row, err := v.get(route, key, 20)
				require.NoError(t, err)
				require.Equal(t, []byte("held"), row.Value)
				return nil
			}))
		}
		checkExpired()
	}
}

func TestV4ControlAdmissionBeforeMutation(t *testing.T) {
	src := newMVCCStore()
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = 7, "held"
	s, _ := v4StageFixture(t, h)
	require.NoError(t, src.PutAt(t.Context(), LegacyListMetaDeltaKey([]byte("x"), 20, 0), []byte("data"), 10, 0))
	_, pages := projectionPages(t, src, h, v4ProjectionLimits{8, 8, 512, 1024})
	raw := pages[0]
	check := func(dst *mvccStore, want error) {
		require.NoError(t, dst.ApplyRaftEntry(t.Context(), 1, func(tx context.Context) error {
			_, err := s.stagePage(tx, dst, raw, sha256.Sum256(raw))
			require.ErrorIs(t, err, want)
			require.Empty(t, dst.memoryEntryScope(tx).staged.controlOverlay)
			return nil
		}))
		require.Zero(t, dst.controlAppliedIndex)
	}
	t.Run("count", func(t *testing.T) {
		dst := newMVCCStore()
		for i := 0; i < maxSnapshotVersionCount-3; i++ {
			dst.raftControl[strconv.Itoa(i)] = nil
		}
		check(dst, ErrInvalidExportBudget)
	})
	t.Run("bytes", func(t *testing.T) {
		dst := newMVCCStore()
		old := maxSnapshotValueSize
		defer func() { maxSnapshotValueSize = old }()
		maxSnapshotValueSize = 1024
		dst.raftControl["unrelated"] = make([]byte, 750)
		check(dst, ErrInvalidExportBudget)
	})
}

func TestV4ControlBudgetRejectsLengthOverflow(t *testing.T) {
	budget := v4ControlBudget{records: 2, remainingBytes: math.MaxInt}
	budget.add(math.MaxInt, math.MaxInt)
	require.ErrorIs(t, budget.err(), ErrInvalidExportBudget)
	budget.add(0, 0)
	require.ErrorIs(t, budget.err(), ErrInvalidExportBudget)
}

func TestV4StreamRefreshRejectsTruncatedCertifiedBudget(t *testing.T) {
	ctx := t.Context()
	src := newMVCCStore()
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = 7, "held"
	s, _ := v4StageFixture(t, h)
	limits := v4ProjectionLimits{8, 8, 512, 1024}
	_, pages := projectionPages(t, src, h, limits)
	raw := pages[0]
	seal, err := v4SourceSeal(t, s, src, limits)
	require.NoError(t, err)
	wire := v4Wire(t, seal)

	for _, backend := range []string{"memory", "pebble"} {
		for _, op := range []string{"create", "seal"} {
			t.Run(backend+"/"+op, func(t *testing.T) {
				f := openParticipantFixture(t, backend, t.TempDir(), "target")
				st := f.RaftControlMetadataStore
				if op == "seal" {
					require.NoError(t, f.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
						_, err := s.stagePage(tx, st, raw, sha256.Sum256(raw))
						return err
					}))
				}
				key := []byte(v4ControlBudgetKey)
				truncated := make([]byte, v4ControlBudgetBytes-1)
				binary.BigEndian.PutUint64(truncated, v4CertifiedBudget|2)
				// Inject persisted corruption below the typed ledger writer.
				require.NoError(t, f.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
					switch sc := v4IndexedScope(tx, st).(type) {
					case *memoryRaftEntry:
						sc.writeControlMetadata(key, truncated, false)
						return nil
					case *raftEntryScope:
						physical, err := raftControlKey(key)
						require.NoError(t, err)
						return sc.writeControlMetadata(physical, truncated, false)
					default:
						return ErrRaftControlScopeRequired
					}
				}))
				require.ErrorIs(t, f.ApplyRaftEntry(ctx, 3, func(tx context.Context) error {
					if op == "seal" {
						return s.stageSeal(tx, st, wire)
					}
					_, err := s.stagePage(tx, st, raw, sha256.Sum256(raw))
					return err
				}), ErrInvalidExportBudget)
				got, err := st.ReadRaftControlMetadata(ctx, key)
				require.NoError(t, err)
				require.Equal(t, truncated, got)
				applied, _, _ := RetirementProgressForTest(t, f.MVCCStore)
				require.EqualValues(t, 2, applied)
			})
		}
	}
}

func TestV4SealBudgetIncludesEntryOverlay(t *testing.T) {
	src := newMVCCStore()
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = 7, "held"
	s, _ := v4StageFixture(t, h)
	limits := v4ProjectionLimits{8, 8, 512, 1024}
	_, pages := projectionPages(t, src, h, limits)
	raw := pages[0]
	seal, err := v4SourceSeal(t, s, src, limits)
	require.NoError(t, err)
	wire := v4Wire(t, seal)
	for _, dst := range []projectionTestStore{newMVCCStore(), openTestMemComparableStore(t, pebbleLegacyKeys), openTestMemComparableStore(t, pebbleMemComparableKeys)} {
		st := raftMetadata(t, dst)
		require.NoError(t, raftEntryApplier(t, dst).ApplyRaftEntry(t.Context(), 1, func(tx context.Context) error {
			// Header, progress, page and seal fit exactly in the logical control section.
			previous := maxSnapshotValueSize
			defer func() { maxSnapshotValueSize = previous }()
			maxSnapshotValueSize = 16 + 5*(16+len(s.key('h', 0))) + len(s.header) + v4ProfileBytes +
				v4PreparedReservation + 16 + sha256.Size + len(raw) + v4SealReservationBytes(len(s.end)) + 16 + len(v4ControlBudgetKey) + v4ControlBudgetBytes
			_, err := s.stagePage(tx, st, raw, sha256.Sum256(raw))
			require.NoError(t, err)
			extra := []byte("unrelated")
			require.NoError(t, st.StageRaftControlMetadata(tx, extra, []byte("v")))
			require.ErrorIs(t, s.stageSeal(tx, st, wire), ErrInvalidExportBudget)
			_, err = st.ReadRaftControlMetadata(tx, s.key('s', 0))
			require.ErrorIs(t, err, ErrKeyNotFound)
			require.NoError(t, st.DeleteRaftControlMetadata(tx, extra))
			require.NoError(t, s.stageSeal(tx, st, wire))
			_, err = s.stagePage(tx, st, raw, sha256.Sum256(raw))
			return err
		}))
	}
}

func checkV4PrivateReads(t *testing.T, v *v4PrivateView, route, key []byte) {
	t.Helper()
	for _, tc := range []struct {
		ts    uint64
		live  bool
		value []byte
	}{{15, true, []byte("base")}, {20, false, nil}, {30, true, []byte{}}, {35, false, nil}, {40, false, nil}, {50, false, nil}} {
		row, err := v.get(route, key, tc.ts)
		if tc.live {
			require.NoError(t, err)
			require.Equal(t, tc.value, row.Value)
		} else {
			require.ErrorIs(t, err, ErrKeyNotFound)
		}
		for _, reverse := range []bool{false, true} {
			for _, keysOnly := range []bool{false, true} {
				var keys [][]byte
				require.NoError(t, v.scan(route, nil, nil, tc.ts, reverse, keysOnly, func(k []byte, r VersionedValue) error {
					keys = append(keys, k)
					if keysOnly {
						require.Nil(t, r.Value)
					} else {
						require.Equal(t, tc.value, r.Value)
					}
					return nil
				}))
				if tc.live {
					require.Equal(t, [][]byte{key}, keys)
				} else {
					require.Empty(t, keys)
				}
			}
		}
	}

}

func checkV4NextGeneration(t *testing.T, tx context.Context, v *v4PrivateView, h *v4.JobHeader, limits v4ProjectionLimits, events []*v4.Event, newStore func() projectionTestStore, route, key []byte) error {
	t.Helper()
	h3 := h.Clone()
	h3.JobID, h3.OwnershipGeneration = 2, "third"
	third, _ := v4StageFixture(t, h3)
	rows, thirdPages := projectionPages(t, v, h3, limits)
	require.Len(t, rows, len(events))
	for i := range rows {
		require.Equal(t, rows[i], events[i])
	}
	nextSeal, err := third.sourceSeal(tx, v, limits)
	require.NoError(t, err)
	fresh := newStore()
	return raftEntryApplier(t, fresh).ApplyRaftEntry(t.Context(), 1, func(next context.Context) error {
		meta := raftMetadata(t, fresh)
		for _, raw := range thirdPages {
			_, err := third.stagePage(next, meta, raw, sha256.Sum256(raw))
			if err != nil {
				return err
			}
		}
		if err := third.stageSeal(next, meta, v4Wire(t, nextSeal)); err != nil {
			return err
		}
		view, err := third.openPrivateView(next, meta)
		require.NoError(t, err)
		base, err := view.get(route, key, 15)
		require.NoError(t, err)
		require.Equal(t, []byte("base"), base.Value)
		_, err = view.get(route, key, 20)
		require.ErrorIs(t, err, ErrKeyNotFound)
		return nil
	})
}

func checkV4ReplayProgress(t *testing.T, tx context.Context, st RaftControlMetadataStore, refreshed *v4Staging, i uint64, key []byte) {
	t.Helper()
	last, count, err := refreshed.progress(tx, st)
	require.NoError(t, err)
	wantLast := 1
	if i >= 4 {
		wantLast = 2
	}
	require.EqualValues(t, wantLast, last)
	require.EqualValues(t, 1, count)
	p, err := refreshed.readPage(tx, st, last)
	require.NoError(t, err)
	require.Equal(t, i >= 4, p.Terminal)
	if i >= 4 {
		require.Nil(t, p.NextCursor)
	} else {
		require.Equal(t, key, p.NextCursor.Key())
		require.EqualValues(t, 10, p.NextCursor.Timestamp())
	}
}

func TestV4PrivateScanAliasRoute(t *testing.T) {
	src, dst := newMVCCStore(), newMVCCStore()
	ctx := t.Context()
	deltaRoute := []byte("x")
	key := LegacyListMetaDeltaKey(deltaRoute, 20, 0)
	baseRoute := ExtractListUserKey(key)
	delta := MarshalListMetaDelta(ListMetaDelta{LenDelta: 1})
	require.NoError(t, src.PutAt(ctx, key, []byte("base"), 10, 0))
	require.NoError(t, src.PutAt(ctx, key, delta, 20, 0))
	h := projectionHeader("d", "z", 5, 30)
	h.JobID, h.OwnershipGeneration = 1, "both"
	s, _ := v4StageFixture(t, h)
	limits := v4ProjectionLimits{1, 1, 512, 1024}
	_, pages := projectionPages(t, src, h, limits)
	seal, err := v4SourceSeal(t, s, src, limits)
	require.NoError(t, err)
	require.NoError(t, dst.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		for _, raw := range pages {
			_, err := s.stagePage(tx, dst, raw, sha256.Sum256(raw))
			require.NoError(t, err)
		}
		require.NoError(t, s.stageSeal(tx, dst, v4Wire(t, seal)))
		v, err := s.openPrivateView(tx, dst)
		require.NoError(t, err)
		for _, reverse := range []bool{false, true} {
			for _, tc := range []struct {
				route []byte
				ts    uint64
				want  [][]byte
			}{
				{baseRoute, 10, [][]byte{[]byte("base")}}, {baseRoute, 20, nil}, {deltaRoute, 10, nil}, {deltaRoute, 20, [][]byte{delta}},
			} {
				var got [][]byte
				require.NoError(t, v.scan(tc.route, nil, nil, tc.ts, reverse, false, func(k []byte, row VersionedValue) error {
					require.Equal(t, key, k)
					got = append(got, row.Value)
					return nil
				}))
				require.Equal(t, tc.want, got)
			}
			require.ErrorIs(t, v.scan([]byte("z"), nil, nil, 20, reverse, false, nil), ErrMigrationOwnership)
		}
		return nil
	}))
}

func (s *v4Staging) stagePage(ctx context.Context, st RaftControlMetadataStore, raw []byte, sourceDigest [32]byte) (*v4.PageAck, error) {
	// Private staging tests exercise storage and replay using fixture authority.
	profile := func(context.Context, [32]byte) (MigrationV4PageLimits, error) {
		return MigrationV4PageLimits{1 << 20, 1 << 20, 256 << 20, 256 << 20}, nil
	}
	evidence := func(context.Context, [32]byte, uint64, MigrationV4PageLimits) (MigrationV4PageEvidence, error) {
		var page v4.Page
		if err := testV4Codec.DecodePage(raw, &page); err != nil {
			return MigrationV4PageEvidence{}, err
		}
		proof := MigrationV4PageEvidence{Digest: sourceDigest}
		events := page.OrderedEvents.Events
		if next := page.NextCursor; next != nil && (len(events) == 0 ||
			!bytes.Equal(events[len(events)-1].RawKey, next.RawKey) || events[len(events)-1].OriginalTS != next.OriginalTS) {
			proof.Skipped = []*v4.Cursor{next}
		}
		return proof, nil
	}
	return s.stageBoundedPage(ctx, st, raw, sourceDigest, profile, evidence)
}

func TestV4MeasuredAppendRecountsButReplayUsesPointReads(t *testing.T) {
	ctx := t.Context()
	src := newMVCCStore()
	dst := openTestMemComparableStore(t, pebbleMemComparableKeys)
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = 7, "held"
	job, _ := v4StageFixture(t, h)
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	require.NoError(t, src.PutAt(ctx, key, []byte("data"), 10, 0))
	limits := v4ProjectionLimits{1, 1, 512, 1024}
	_, pages := projectionPages(t, src, h, limits)
	require.Len(t, pages, 2)
	seal, err := v4SourceSeal(t, job, src, limits)
	require.NoError(t, err)
	sealRaw := v4Wire(t, seal)

	require.NoError(t, dst.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		_, err := job.stagePage(tx, dst, pages[0], sha256.Sum256(pages[0]))
		return err
	}))
	require.NoError(t, dst.ApplyRaftEntry(ctx, 2, func(tx context.Context) error {
		batch := dst.raftEntryScopeFrom(tx).batch
		physical := dst.keys.meta([]byte(RaftControlMetadataPrefix + "unrelated"))
		// Uncertified appends require a recount. Acknowledged page
		// replays must still use only the job's own records.
		require.NoError(t, batch.Set(physical, []byte{0xff}, nil))
		_, err := job.stagePage(tx, dst, pages[1], sha256.Sum256(pages[1]))
		require.Error(t, err)
		require.NoError(t, batch.Delete(physical, nil))
		_, err = job.stagePage(tx, dst, pages[1], sha256.Sum256(pages[1]))
		require.NoError(t, err)
		require.NoError(t, batch.Set(physical, []byte{0xff}, nil))
		for _, raw := range [][]byte{pages[0], pages[1]} {
			_, err := job.stagePage(tx, dst, raw, sha256.Sum256(raw))
			require.NoError(t, err)
		}
		require.Error(t, job.stageSeal(tx, dst, sealRaw))
		require.NoError(t, batch.Delete(physical, nil))
		return job.stageSeal(tx, dst, sealRaw)
	}))
}
