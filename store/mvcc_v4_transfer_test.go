package store

import (
	"context"
	"crypto/sha256"
	"testing"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/stretchr/testify/require"
)

func commitV4Opening(t *testing.T, dst interface {
	RaftControlMetadataStore
	ApplyRaftEntry(context.Context, uint64, func(context.Context) error) error
}, job *v4Staging, auth MigrationV4TransferAuthority) {
	t.Helper()
	require.NoError(t, dst.ApplyRaftEntry(t.Context(), 1, func(tx context.Context) error {
		target, err := OpenMigrationV4Transfer(tx, dst, job.identity.TargetGroupID, job.header, MigrationV4PageLimits{}, auth)
		require.NoError(t, err)
		_, err = target.StageHeader()
		return err
	}))
}

func TestV4TransferReplay(t *testing.T) {
	src, dst := newMVCCStore(), openTestMemComparableStore(t, pebbleMemComparableKeys)
	h := projectionHeader("d", "m", 12, 40)
	h.JobID, h.OwnershipGeneration = 1, "private"
	job, raw := v4StageFixture(t, h)
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	ctx := t.Context()
	require.NoError(t, src.PutAt(ctx, key, []byte("anchor"), 10, 0))
	require.NoError(t, src.PutAt(ctx, key, MarshalListMetaDelta(ListMetaDelta{LenDelta: 1}), 20, 0))
	require.NoError(t, src.DeleteAt(ctx, key, 30))
	limits := MigrationV4PageLimits{1, 1, 1024, 2048}
	receipts := make(map[uint64]MigrationV4PageEvidence)
	targetAuthority := v4TestPageAuthority(job, limits, receipts)
	commitV4Opening(t, dst, job, targetAuthority)
	sourceAuthority := targetAuthority
	sourceAuthority.ResolveSource = ordinaryV4Fixture
	var pageCount int
	var seal []byte
	require.NoError(t, src.ApplyRaftEntry(ctx, 1, func(tx context.Context) error {
		export, err := OpenMigrationV4Transfer(tx, src, h.SourceGroupID, raw, limits, sourceAuthority)
		require.NoError(t, err)
		var prior *v4.Cursor
		for seq := uint64(1); seq <= 4; seq++ {
			wire, evidence, err := export.ExportPageEvidence(seq, prior)
			digest := evidence.Digest
			require.NoError(t, err)
			var p v4.Page
			require.NoError(t, testV4Codec.DecodePage(wire, &p))
			pageCount++
			receipts[seq] = evidence
			for retry := range uint64(2) {
				require.NoError(t, dst.ApplyRaftEntry(ctx, seq*2+retry, func(next context.Context) error {
					localLimits, authority := limits, targetAuthority
					if retry != 0 {
						localLimits = MigrationV4PageLimits{1, 1, 1, 1}
						authority.PageProfile = nil
						authority.SourcePageEvidence = nil
					}
					target, err := OpenMigrationV4Transfer(next, dst, h.TargetGroupID, raw, localLimits, authority)
					require.NoError(t, err)
					if seq == 1 && retry == 0 {
						_, err = target.StageHeader()
						require.NoError(t, err)
					}
					ack, err := target.StagePage(wire, digest)
					require.NoError(t, err)
					require.Equal(t, digest[:], ack.PageDigest)
					return nil
				}))
			}
			if p.Terminal {
				break
			}
			prior = p.NextCursor
		}
		end, err := export.SourceSeal()
		require.NoError(t, err)
		require.EqualValues(t, 3, end.EventCount)
		seal = v4Wire(t, end)
		return nil
	}))
	require.Equal(t, 4, pageCount)
	require.NoError(t, dst.ApplyRaftEntry(ctx, 10, func(tx context.Context) error {
		target, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupID, raw, limits, targetAuthority)
		require.NoError(t, err)
		require.NoError(t, target.StageSeal(seal))
		view, err := job.openPrivateView(tx, dst)
		require.NoError(t, err)
		route := ExtractListUserKey(key)
		row, err := view.record(route, key, 12)
		require.NoError(t, err)
		require.Equal(t, VersionedValue{TS: 10, Value: []byte("anchor")}, row)
		_, err = view.record(route, key, 20)
		require.ErrorIs(t, err, ErrKeyNotFound)
		row, err = view.record(route, key, 30)
		require.NoError(t, err)
		require.Equal(t, VersionedValue{TS: 30, Tombstone: true}, row)
		return nil
	}))
}

func TestV4TransferRejectsUnknownProof(t *testing.T) {
	st := newMVCCStore()
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = 1, "private"
	_, raw := v4StageFixture(t, h)
	var auth v4.AuthenticatedHeader
	require.NoError(t, testV4Codec.DecodeAuthenticatedHeader(raw, &auth))
	auth.AuthorityProof = []byte("unknown")
	require.NoError(t, st.ApplyRaftEntry(t.Context(), 1, func(tx context.Context) error {
		limits := MigrationV4PageLimits{1, 1, 1024, 2048}
		session, err := OpenMigrationV4Transfer(tx, st, h.TargetGroupID, raw, limits, MigrationV4TransferAuthority{})
		require.ErrorIs(t, err, ErrMigrationOwnership)
		require.Nil(t, session)
		session, err = OpenMigrationV4Transfer(tx, st, h.TargetGroupID, raw, limits, MigrationV4TransferAuthority{Codec: testV4Codec})
		require.ErrorIs(t, err, ErrMigrationOwnership)
		require.Nil(t, session)
		session, err = OpenMigrationV4Transfer(tx, st, h.TargetGroupID, v4Wire(t, &auth), limits, MigrationV4TransferAuthority{Codec: testV4Codec, VerifyHeader: verifyV4Fixture})
		require.ErrorIs(t, err, ErrMigrationOwnership)
		require.Nil(t, session)
		session, err = OpenMigrationV4Transfer(tx, st, 99, raw, limits, MigrationV4TransferAuthority{Codec: testV4Codec, VerifyHeader: verifyV4Fixture})
		require.ErrorIs(t, err, ErrMigrationOwnership)
		require.Nil(t, session)
		return nil
	}))
}

func TestV4TransferTargetBudgets(t *testing.T) {
	src, dst := newMVCCStore(), newMVCCStore()
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = 1, "private"
	job, header := v4StageFixture(t, h)
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	for _, ts := range []uint64{10, 20} {
		require.NoError(t, src.PutAt(t.Context(), key, []byte("v"), ts, 0))
	}
	_, pages := projectionPages(t, src, h, MigrationV4PageLimits{2, 2, 1024, 2048})
	raw := pages[0]
	digest := sha256.Sum256(raw)
	receipts := map[uint64]MigrationV4PageEvidence{1: {Digest: digest}}
	exact := MigrationV4PageLimits{2, 2, 2 * len(key), len(raw)}
	commitV4Opening(t, dst, job, v4TestPageAuthority(job, exact, receipts))
	require.NoError(t, dst.ApplyRaftEntry(t.Context(), 2, func(tx context.Context) error {
		for _, limits := range []MigrationV4PageLimits{
			{1, 2, 1024, 2048}, {2, 1, 1024, 2048}, {2, 2, 2*len(key) - 1, 2048}, {2, 2, 1024, len(raw) - 1},
		} {
			trial := newMVCCStore()
			commitV4Opening(t, trial, job, v4TestPageAuthority(job, limits, receipts))
			require.ErrorIs(t, trial.ApplyRaftEntry(t.Context(), 2, func(ctx context.Context) error {
				target, err := OpenMigrationV4Transfer(ctx, trial, h.TargetGroupID, header, MigrationV4PageLimits{}, v4TestPageAuthority(job, limits, receipts))
				require.NoError(t, err)
				_, err = target.StageHeader()
				require.NoError(t, err)
				ack, err := target.StagePage(raw, digest)
				require.Nil(t, ack)
				return err
			}), ErrInvalidExportBudget)
			stored, err := trial.ReadRaftControlMetadata(t.Context(), job.key('h', 0))
			require.NoError(t, err)
			require.Equal(t, header, stored)
			_, err = trial.ReadRaftControlMetadata(t.Context(), job.key('p', 1))
			require.ErrorIs(t, err, ErrKeyNotFound)
		}
		target, err := OpenMigrationV4Transfer(tx, dst, h.TargetGroupID, header, MigrationV4PageLimits{}, v4TestPageAuthority(job, exact, receipts))
		require.NoError(t, err)
		_, err = target.StageHeader()
		require.NoError(t, err)
		_, err = target.StagePage(raw, digest)
		return err
	}))
}

func ordinaryV4Fixture(context.Context, *v4.JobHeader) (MigrationV4SourceSelection, error) {
	return MigrationV4SourceSelection{OrdinaryMVCC: true}, nil
}

func v4TestPageAuthority(job *v4Staging, limits MigrationV4PageLimits, receipts map[uint64]MigrationV4PageEvidence) MigrationV4TransferAuthority {
	return MigrationV4TransferAuthority{
		Codec:        testV4Codec,
		VerifyHeader: verifyV4Fixture,
		PageProfile: func(_ context.Context, header [32]byte) (MigrationV4PageLimits, error) {
			if header != job.headerDigest {
				return MigrationV4PageLimits{}, ErrMigrationOwnership
			}
			return limits, nil
		},
		SourcePageEvidence: func(_ context.Context, header [32]byte, seq uint64, profile MigrationV4PageLimits) (MigrationV4PageEvidence, error) {
			evidence, ok := receipts[seq]
			if !ok || header != job.headerDigest || limits != profile {
				return MigrationV4PageEvidence{}, ErrMigrationOwnership
			}
			return evidence, nil
		},
	}
}
