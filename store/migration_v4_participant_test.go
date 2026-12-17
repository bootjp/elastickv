package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"maps"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/cockroachdb/pebble/v2/vfs/errorfs"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// The fixture supplies the drained catalog fence. Read it through the
// entry view to exercise ordering and recovery.
type participantFixture struct {
	MVCCStore
	RaftControlMetadataStore
	RaftEntryApplier
	local raftbootstrap.Identity
}

func participantBackend(t *testing.T, st MVCCStore, role string) participantFixture {
	t.Helper()
	return participantFixture{st, raftMetadata(t, st), raftEntryApplier(t, st), fixtureParticipantIdentity(role)}
}

func fixtureParticipantIdentity(role string) raftbootstrap.Identity {
	switch role {
	case "source":
		return raftbootstrap.Identity{Group: 1, Cluster: raftbootstrap.UUID{1}}
	case "target":
		return raftbootstrap.Identity{Group: 2, Cluster: raftbootstrap.UUID{2}}
	default:
		panic("unknown fixture role")
	}
}

func (f participantFixture) v4ParticipantIdentity() raftbootstrap.Identity { return f.local }

// Generic receipt mutations should consult only the entry scope. Checking
// for any additional context marker would make authorization caller-dependent.
type participantScopeContext struct {
	context.Context
	t *testing.T
}

func (c participantScopeContext) Value(key any) any {
	switch key.(type) {
	case memoryEntryKey, raftEntryScopeKey:
	default:
		c.t.Errorf("unexpected context key for generic receipt mutation: %T", key)
	}
	return c.Context.Value(key)
}

func (f participantFixture) readV4ParticipantEvidence(ctx context.Context, job uint64) (v4ParticipantEvidence, error) {
	var e v4ParticipantEvidence
	raw, err := f.ReadRaftControlMetadata(ctx, binary.BigEndian.AppendUint64([]byte("fixture/v4/fence/"), job))
	if err == nil {
		err = decodeOnlineTransfer(raw, &e)
	}
	return e, err
}

func (f participantFixture) ReadMVCCHistoryHold(ctx context.Context) (MVCCHistoryHold, MVCCHistoryWatermarks, bool, error) {
	if disk, ok := f.MVCCStore.(*pebbleStore); ok {
		return disk.ReadMVCCHistoryHold(ctx)
	}
	// Memory has no retention worker or pending GC watermark. Model the
	// pending observation for the negative case, and use the real floor.
	memory, ok := f.MVCCStore.(*mvccStore)
	if !ok {
		return MVCCHistoryHold{}, MVCCHistoryWatermarks{}, false, ErrNotSupported
	}
	marks := MVCCHistoryWatermarks{Committed: memory.MinRetainedTS()}
	if _, err := f.ReadRaftControlMetadata(ctx, []byte("fixture/v4/pending")); err == nil {
		marks.Pending = 1
	} else if !errors.Is(err, ErrKeyNotFound) {
		return MVCCHistoryHold{}, marks, false, err
	}
	raw, err := f.ReadRaftControlMetadata(ctx, mvccHistoryHoldKey)
	if errors.Is(err, ErrKeyNotFound) {
		return MVCCHistoryHold{}, marks, false, nil
	}
	var state mvccHistoryState
	if err == nil {
		err = decodeOnlineTransfer(raw, &state)
	}
	return state.Hold, marks, err == nil, err
}

func (f participantFixture) put(t *testing.T, index uint64, key []byte, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	require.NoError(t, err)
	require.NoError(t, f.ApplyRaftEntry(t.Context(), index, func(tx context.Context) error {
		return f.StageRaftControlMetadata(tx, key, raw)
	}))
}

func (f participantFixture) putEvidence(t *testing.T, index uint64, e v4ParticipantEvidence) {
	t.Helper()
	f.put(t, index, binary.BigEndian.AppendUint64([]byte("fixture/v4/fence/"), e.Fence.JobID), e)
}

// Memory has no typed retention worker. Model its published hold in the
// fixture's private entry overlay, alongside the real committed floor.
func (f participantFixture) setMemoryHold(t *testing.T, index uint64, hold MVCCHistoryHold, release bool) {
	t.Helper()
	raw, err := json.Marshal(mvccHistoryState{Hold: hold})
	require.NoError(t, err)
	require.NoError(t, f.ApplyRaftEntry(t.Context(), index, func(tx context.Context) error {
		memory, ok := f.MVCCStore.(*mvccStore)
		require.True(t, ok)
		sc := memory.memoryEntryScope(tx)
		sc.writeControlMetadata(mvccHistoryHoldKey, raw, release)
		return nil
	}))
}

func (f participantFixture) putPolicy(t *testing.T, index uint64, e v4ParticipantEvidence) {
	t.Helper()
	f.putPolicyRecord(t, index, participantPolicy(e))
}

func participantPolicy(e v4ParticipantEvidence) raftbootstrap.PolicyRecord {
	return raftbootstrap.PolicyRecord{
		Version: raftbootstrap.PolicyRouteVersion, Identity: e.Local, BaselineDigest: raftbootstrap.Digest{1},
		Minimum: raftbootstrap.Versions{Entry: 1, Snapshot: 1, Session: 1}, ActivationIndex: 3, Generation: 1,
		LastConfigurationIndex: e.Configuration.Index, Configuration: e.Configuration,
	}
}

func (f participantFixture) activateRoute(t *testing.T, e v4ParticipantEvidence, dedicatedControl bool) {
	t.Helper()
	logical := e.Activation
	logical.Index, logical.EntryDigest = 3, [32]byte{9}
	inventory := MigrationDrainInventory{Group: logical.Group, Lineage: logical.Lineage, Index: 4, CatalogIndex: 7, FenceDigest: [32]byte{2}, Jobs: []MigrationDrainJob{}}
	attempt, err := inventory.ActivationAttempt()
	require.NoError(t, err)
	record := RouteActivationRecord{Entry: e.Activation, Logical: logical, Attempt: attempt, DedicatedData: true, DedicatedControl: dedicatedControl}
	if memory, ok := f.MVCCStore.(*mvccStore); ok {
		// The memory snapshot producer has no native route activation FSM.
		f.putPolicy(t, 5, e)
		marker, err := record.MarshalBinary()
		require.NoError(t, err)
		drain, err := encodeMigrationDrainInventory(inventory)
		require.NoError(t, err)
		memory.raftControl[string(mvccActivationKey)] = logical.encode()
		memory.raftControl[migrationDrainInventoryKey] = drain
		memory.raftControl[migrationMarker] = marker
		return
	}
	disk, ok := f.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	require.NoError(t, f.ApplyRaftEntry(t.Context(), 2, func(tx context.Context) error {
		return f.StageRaftControlMetadata(tx, []byte(migrationMarker), []byte{byte(raftbootstrap.PolicyAdoptionVersion)})
	}))
	require.NoError(t, f.ApplyRaftEntry(t.Context(), 3, func(tx context.Context) error {
		return disk.StageMVCCActivation(tx, logical)
	}))
	require.NoError(t, publishDrainInventory(t, disk, inventory))
	key, err := raftbootstrap.PolicyMetadataKey(e.Local)
	require.NoError(t, err)
	raw, err := raftbootstrap.MarshalPolicyRecord(participantPolicy(e))
	require.NoError(t, err)
	require.NoError(t, f.ApplyRaftEntry(t.Context(), 5, func(tx context.Context) error {
		if err := f.StageRaftControlMetadata(tx, key, raw); err != nil {
			return err
		}
		return disk.StageRouteActivation(tx, record)
	}))
}

func (f participantFixture) putPolicyRecord(t *testing.T, index uint64, policy raftbootstrap.PolicyRecord) {
	t.Helper()
	key, err := raftbootstrap.PolicyMetadataKey(policy.Identity)
	require.NoError(t, err)
	raw, err := raftbootstrap.MarshalPolicyRecord(policy)
	require.NoError(t, err)
	require.NoError(t, f.ApplyRaftEntry(t.Context(), index, func(tx context.Context) error {
		return f.StageRaftControlMetadata(tx, key, raw)
	}))
}

func (f participantFixture) seed(t *testing.T, role string) (v4ParticipantPrepare, v4ParticipantEvidence) {
	t.Helper()
	return f.seedCapture(t, role, 5)
}

func (f participantFixture) seedCapture(t *testing.T, role string, captureIndex uint64) (v4ParticipantPrepare, v4ParticipantEvidence) {
	t.Helper()
	return f.seedLayout(t, role, captureIndex, false)
}

func (f participantFixture) seedLayout(t *testing.T, role string, captureIndex uint64, dedicatedControl bool) (v4ParticipantPrepare, v4ParticipantEvidence) {
	t.Helper()
	return f.seedHistory(t, role, captureIndex, dedicatedControl, false)
}

func (f participantFixture) seedHistory(t *testing.T, role string, captureIndex uint64, dedicatedControl, confirmed bool) (v4ParticipantPrepare, v4ParticipantEvidence) {
	t.Helper()
	ctx := t.Context()
	source := fixtureParticipantIdentity("source")
	target := fixtureParticipantIdentity("target")
	local := source
	start, end := []byte("m"), []byte("z")
	if role == "target" {
		local = target
		start = binary.BigEndian.AppendUint64([]byte("!dist|migstage|"), 11)
		start = append(start, '|')
		end = PrefixScanEnd(start)
	}
	hold := MVCCHistoryHold{Source: MigrationCaptureIdentity{SourceGroupID: local.Group, JobID: 11, Index: captureIndex,
		Generation: 1, Lineage: [32]byte{3}}, Start: start, End: end, ConfigurationIndex: 2, PrepareIndex: 6, Floor: 5}
	e := v4ParticipantEvidence{
		Fence: v4ParticipantFence{JobID: 11, CatalogVersion: 7, ParentRouteID: 3, ChildRouteID: 4,
			Source: source, Target: target, Attempt: [32]byte{1}, ChildHash: [32]byte{2}, Manifest: [32]byte{3},
			ChildStart: []byte("m"), ChildEnd: []byte("z"), OwnershipGeneration: "0123456789abcdef",
			Cut: 20, Profile: MigrationV4PageLimits{ScanRows: 32, Rows: 8, KeyBytes: 1024, Bytes: 4096}},
		Local: local, ConfirmedHold: hold,
		Configuration: raftbootstrap.Configuration{Index: 2,
			State: raftbootstrap.ConfState{Voters: []uint64{1}, Learners: []uint64{2}},
			Members: []raftbootstrap.Member{{ID: 1, Address: "one:123", PublicKeyDigest: raftbootstrap.Digest{1}},
				{ID: 2, Address: "two:123", PublicKeyDigest: raftbootstrap.Digest{2}}}},
		Activation: MVCCActivation{Group: local.Group, Lineage: local.Cluster, ConfigurationIndex: 2, Index: 5,
			Term: 1, EntryDigest: [32]byte{4}},
	}
	activateVersionAdoptionForTest(t, f.MVCCStore)
	require.NoError(t, f.PutAt(ctx, MigrationConfigurationIndexKey(), binary.BigEndian.AppendUint64(nil, 2), 1, 0))
	require.NoError(t, f.PutAt(ctx, []byte("n"), []byte("visible"), 10, 0))
	f.activateRoute(t, e, dedicatedControl)
	roster, err := raftbootstrap.ConfigurationDigest(e.Configuration)
	require.NoError(t, err)
	var confirmedAt uint64
	if disk, ok := f.MVCCStore.(*pebbleStore); ok {
		prepared := hold
		prepared.Floor = 0
		_, err := disk.ApplyMVCCHistoryHold(ctx, 6, prepared, MVCCHistoryPrepare)
		require.NoError(t, err)
		if confirmed {
			confirmedAt = 7
			_, err = disk.ConfirmV4HistoryHold(ctx, confirmedAt, hold, e.Activation, roster)
		} else {
			_, err = disk.ApplyMVCCHistoryHold(ctx, 7, hold, MVCCHistoryConfirm)
		}
		require.NoError(t, err)
	} else {
		memory, ok := f.MVCCStore.(*mvccStore)
		require.True(t, ok)
		memory.SetMinRetainedTS(hold.Floor)
		f.setMemoryHold(t, 7, hold, false)
	}
	e.ConfirmedRoster = roster
	// Each fixture reserves capacity for its evidence and local control rows.
	e.Capacity = v4ParticipantCapacity{Applied: 8, Roster: roster, Members: map[uint64]v4ControlUsage{
		1: {Records: 16, Bytes: 16 << 10}, 2: {Records: 16, Bytes: 32 << 10},
	}}
	f.putEvidence(t, 8, e)
	return v4ParticipantPrepare{e.Fence, role, 2, roster, e.Activation, hold, confirmedAt}, e
}

func (f participantFixture) check(t *testing.T, index uint64, receipt []byte) {
	t.Helper()
	applied, epoch, records := RetirementProgressForTest(t, f.MVCCStore)
	require.Equal(t, index, applied)
	require.EqualValues(t, 1, epoch)
	require.Zero(t, records)
	got, err := f.ReadRaftControlMetadata(t.Context(), v4ParticipantKey(11))
	if receipt == nil {
		require.ErrorIs(t, err, ErrKeyNotFound)
	} else {
		require.NoError(t, err)
		require.Equal(t, receipt, got)
	}
	value, err := f.GetAt(t.Context(), []byte("n"), 20)
	require.NoError(t, err)
	require.Equal(t, []byte("visible"), value)
	version, present, err := f.LatestCommitTS(t.Context(), []byte("n"))
	require.NoError(t, err)
	require.True(t, present)
	require.EqualValues(t, 10, version)
	require.EqualValues(t, 10, f.LastCommitTS())
}

func openParticipantFixture(t *testing.T, backend, dir, role string) participantFixture {
	t.Helper()
	if backend == "pebble" {
		st, err := NewPebbleStore(dir)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		return participantBackend(t, st, role)
	}
	st := NewMVCCStore()
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	return participantBackend(t, st, role)
}

func TestV4ParticipantPrepare(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		for _, role := range []string{"source", "target"} {
			t.Run(backend+"/"+role, func(t *testing.T) {
				ctx := t.Context()
				f := openParticipantFixture(t, backend, t.TempDir(), role)
				p, _ := f.seed(t, role)
				receipt, err := applyV4ParticipantPrepare(ctx, f, 9, p)
				require.NoError(t, err)
				want, err := json.Marshal(v4ParticipantReceipt{9, p})
				require.NoError(t, err)
				require.Equal(t, want, receipt)
				f.check(t, 9, receipt)
				for _, index := range []uint64{9, 10} {
					got, err := applyV4ParticipantPrepare(ctx, f, index, p)
					require.NoError(t, err)
					require.Equal(t, receipt, got)
					f.check(t, index, receipt)
				}
				conflict := p
				conflict.Attempt[0]++
				got, err := applyV4ParticipantPrepare(ctx, f, 11, conflict)
				require.ErrorIs(t, err, errV4ParticipantConflict)
				require.Nil(t, got)
				f.check(t, 11, receipt)
				changed := p
				changed.Cut++
				got, err = applyV4ParticipantPrepare(ctx, f, 12, changed)
				require.ErrorIs(t, err, errV4ParticipantConflict)
				require.Nil(t, got)
				f.check(t, 12, receipt)

				key := v4ParticipantKey(p.JobID)
				require.ErrorIs(t, f.ApplyRaftEntry(ctx, 13, func(tx context.Context) error {
					err := f.DeleteRaftControlMetadata(participantScopeContext{tx, t}, key)
					require.ErrorIs(t, err, errV4ParticipantEvidence)
					return nil // a rejected mutation must poison the scope
				}), errV4ParticipantEvidence)
				require.ErrorIs(t, f.ApplyRaftEntry(ctx, 13, func(tx context.Context) error {
					err := f.StageRaftControlMetadata(participantScopeContext{tx, t}, key, []byte("replacement"))
					require.ErrorIs(t, err, errV4ParticipantEvidence)
					return nil
				}), errV4ParticipantEvidence)
				f.check(t, 12, receipt)

				snapshot, err := f.Snapshot()
				require.NoError(t, err)
				var data bytes.Buffer
				_, err = snapshot.WriteTo(&data)
				require.NoError(t, err)
				require.NoError(t, snapshot.Close())
				otherRole := "target"
				if role == "target" {
					otherRole = "source"
				}
				foreign := openParticipantFixture(t, backend, t.TempDir(), otherRole)
				require.NoError(t, foreign.Restore(bytes.NewReader(data.Bytes())))
				for _, id := range []raftbootstrap.Identity{foreign.local,
					{Group: f.local.Group, Cluster: foreign.local.Cluster},
					{Group: foreign.local.Group, Cluster: f.local.Cluster},
				} {
					replica := foreign
					replica.local = id
					got, err := applyV4ParticipantPrepare(ctx, replica, 13, p)
					require.ErrorIs(t, err, errV4ParticipantEvidence)
					require.Nil(t, got)
					replica.check(t, 12, receipt)
				}
				dir := t.TempDir()
				recovered := openParticipantFixture(t, backend, dir, role)
				require.NoError(t, recovered.Restore(&data))
				recovered.check(t, 12, receipt)
				if backend == "pebble" {
					require.NoError(t, recovered.Close())
					recovered = openParticipantFixture(t, backend, dir, role)
				}
				got, err = applyV4ParticipantPrepare(ctx, recovered, 13, p)
				require.NoError(t, err)
				require.Equal(t, receipt, got)
				recovered.check(t, 13, receipt)
			})
		}
	}
}

func TestV4ParticipantPreparePreEntry(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		for _, failure := range []string{"local identity", "learner", "policy learner", "configuration", "released", "pending", "activation", "fence", "manifest", "profile"} {
			t.Run(backend+"/"+failure, func(t *testing.T) {
				f := openParticipantFixture(t, backend, t.TempDir(), "source")
				p, e := f.seed(t, "source")
				applied := f.invalidateEvidence(t, failure, &p, e)
				got, err := applyV4ParticipantPrepare(t.Context(), f, 10, p)
				require.ErrorIs(t, err, errV4ParticipantEvidence)
				require.Nil(t, got)
				f.check(t, applied, nil)
			})
		}
		t.Run(backend+"/nested", func(t *testing.T) {
			ctx := t.Context()
			f := openParticipantFixture(t, backend, t.TempDir(), "source")
			p, _ := f.seed(t, "source")
			err := f.ApplyRaftEntry(ctx, 10, func(tx context.Context) error {
				if err := f.StageRaftControlMetadata(tx, []byte("fixture/uncommitted"), []byte{1}); err != nil {
					return err
				}
				_, err := applyV4ParticipantPrepare(tx, f, 10, p)
				return err
			})
			require.ErrorIs(t, err, ErrRaftControlScopeRequired)
			f.check(t, 8, nil)
		})
	}
}

func (f *participantFixture) invalidateEvidence(t *testing.T, failure string, p *v4ParticipantPrepare, e v4ParticipantEvidence) uint64 {
	t.Helper()
	ctx := t.Context()
	switch failure {
	case "learner":
		e.Configuration.Members[1].PublicKeyDigest[2]++
		var err error
		p.Roster, err = raftbootstrap.ConfigurationDigest(e.Configuration)
		require.NoError(t, err)
		f.putEvidence(t, 9, e)
		return 9
	case "policy learner":
		e.Configuration.State.Learners = nil
		e.Configuration.Members = e.Configuration.Members[:1]
		f.putPolicy(t, 9, e)
		return 9
	case "configuration":
		require.NoError(t, f.ApplyRaftEntry(ctx, 9, func(tx context.Context) error {
			return f.StageRaftEntryMutationsPreservingLastCommitTS(tx, []*KVPairMutation{{
				Key: MigrationConfigurationIndexKey(), Value: binary.BigEndian.AppendUint64(nil, 9),
			}}, nil, 11, 11)
		}))
		return 9
	case "released":
		raw, err := f.ReadRaftControlMetadata(ctx, mvccHistoryHoldKey)
		require.NoError(t, err)
		require.ErrorIs(t, f.ApplyRaftEntry(ctx, 9, func(tx context.Context) error {
			return f.DeleteRaftControlMetadata(tx, mvccHistoryHoldKey)
		}), ErrStaleMVCCHistoryHold)
		if disk, ok := f.MVCCStore.(*pebbleStore); ok {
			_, err := disk.ApplyMVCCHistoryHold(ctx, 9, p.Hold, MVCCHistoryRelease)
			require.NoError(t, err)
			prepared := p.Hold
			prepared.Floor = 0
			_, err = disk.ApplyMVCCHistoryHold(ctx, prepared.PrepareIndex, prepared, MVCCHistoryPrepare)
			require.ErrorIs(t, err, ErrStaleMVCCHistoryHold)
			_, err = disk.ApplyMVCCHistoryHold(ctx, 7, p.Hold, MVCCHistoryConfirm)
			require.ErrorIs(t, err, ErrStaleMVCCHistoryHold)
			prepared.PrepareIndex = 9
			_, err = disk.ApplyMVCCHistoryHold(ctx, 9, prepared, MVCCHistoryPrepare)
			require.ErrorIs(t, err, ErrStaleMVCCHistoryHold)
		} else {
			f.setMemoryHold(t, 9, p.Hold, true)
		}
		require.ErrorIs(t, f.ApplyRaftEntry(ctx, 10, func(tx context.Context) error {
			return f.StageRaftControlMetadata(tx, mvccHistoryHoldKey, raw)
		}), ErrStaleMVCCHistoryHold)
		_, marks, present, err := f.ReadMVCCHistoryHold(ctx)
		require.NoError(t, err)
		require.False(t, present)
		require.Equal(t, p.Hold.Floor, marks.Committed)
		return 9
	case "pending":
		if disk, ok := f.MVCCStore.(*pebbleStore); ok {
			disk.mtx.Lock()
			err := disk.setPendingMinRetainedTSLocked(p.Hold.Floor+1, disk.raftApplyWriteOpts())
			disk.mtx.Unlock()
			require.NoError(t, err)
		} else {
			f.put(t, 9, []byte("fixture/v4/pending"), true)
			return 9
		}
	default:
		f.changePrepareBinding(failure, p)
	}
	return 8
}

func (f *participantFixture) changePrepareBinding(failure string, p *v4ParticipantPrepare) {
	switch failure {
	case "local identity":
		f.local = p.Target
	case "activation":
		p.Activation.EntryDigest[0]++
	case "fence":
		p.ChildHash[0]++
	case "manifest":
		p.Manifest[0]++
	case "profile":
		p.Profile.Rows++
	default:
		panic("unknown fixture case")
	}
}

func TestV4ParticipantPreparePinsHistoryHold(t *testing.T) {
	for _, role := range []string{"source", "target"} {
		t.Run(role, func(t *testing.T) {
			ctx := t.Context()
			f := openParticipantFixture(t, "pebble", t.TempDir(), role)
			p, _ := f.seed(t, role)
			receipt, err := applyV4ParticipantPrepare(ctx, f, 9, p)
			require.NoError(t, err)
			disk, ok := f.MVCCStore.(*pebbleStore)
			require.True(t, ok)
			_, err = disk.ApplyMVCCHistoryHold(ctx, 10, p.Hold, MVCCHistoryRelease)
			require.ErrorIs(t, err, ErrMVCCHistoryHeld)
			require.NotErrorIs(t, err, ErrStaleMVCCHistoryHold)
			require.ErrorIs(t, disk.Compact(ctx, p.Hold.Floor+1), ErrMVCCHistoryHeld)
			replacement := p.Hold
			replacement.Floor, replacement.PrepareIndex = 0, 11
			_, err = disk.ApplyMVCCHistoryHold(ctx, 11, replacement, MVCCHistoryPrepare)
			require.ErrorIs(t, err, ErrStaleMVCCHistoryHold)
			hold, marks, present, err := disk.ReadMVCCHistoryHold(ctx)
			require.NoError(t, err)
			require.True(t, present)
			require.Equal(t, p.Hold, hold)
			require.Equal(t, MVCCHistoryWatermarks{Committed: hold.Floor}, marks)
			f.check(t, 9, receipt)
		})
	}
}

func TestV4ParticipantPreparePinsMemoryCompaction(t *testing.T) {
	ctx := t.Context()
	f := openParticipantFixture(t, "memory", "", "source")
	key := []byte("n")
	require.NoError(t, f.PutAt(ctx, key, []byte("anchor"), 5, 0))
	require.NoError(t, f.PutAt(ctx, key, []byte("successor"), 6, 0))
	p, _ := f.seed(t, "source")
	receipt, err := applyV4ParticipantPrepare(ctx, f, 9, p)
	require.NoError(t, err)
	require.ErrorIs(t, f.Compact(ctx, p.Hold.Floor+1), ErrMVCCHistoryHeld)
	memory, ok := f.MVCCStore.(*mvccStore)
	require.True(t, ok)
	memory.SetMinRetainedTS(p.Hold.Floor + 1)
	require.Equal(t, p.Hold.Floor, memory.MinRetainedTS())
	value, err := f.GetAt(ctx, key, p.Hold.Floor)
	require.NoError(t, err)
	require.Equal(t, []byte("anchor"), value)
	retry, err := applyV4ParticipantPrepare(ctx, f, 10, p)
	require.NoError(t, err)
	require.Equal(t, receipt, retry)
	f.check(t, 10, receipt)
}

func fenceParticipantReclamation(t *testing.T, disk *pebbleStore, hold MVCCHistoryHold, index uint64) {
	t.Helper()
	require.NoError(t, disk.ApplyTargetStagedReadinessAt(t.Context(), TargetStagedReadinessState{
		JobID: hold.Source.JobID, MigrationJobID: hold.Source.JobID, Armed: true, SourceReadFence: true,
		SourceWriteFence: true, MinWriteTSExclusive: hold.Floor, RetentionPinTS: hold.Floor,
		RouteStart: hold.Start, RouteEnd: hold.End,
	}, index))
}

func TestV4ParticipantPreparePinsReclamationAnchor(t *testing.T) {
	ctx := t.Context()
	f := openParticipantFixture(t, "pebble", t.TempDir(), "source")
	key := []byte("p")
	require.NoError(t, f.PutAt(ctx, key, []byte("old"), 1, 0))
	require.NoError(t, f.DeleteAt(ctx, key, 5))
	p, _ := f.seed(t, "source")
	receipt, err := applyV4ParticipantPrepare(ctx, f, 9, p)
	require.NoError(t, err)
	disk, ok := f.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	fenceParticipantReclamation(t, disk, p.Hold, 10)
	reclaim := MVCCHistoryReclamation{Hold: p.Hold, Key: key, AnchorTS: p.Hold.Floor,
		AnchorDigest: MVCCPromotionDigest(MVCCVersion{Key: key, CommitTS: p.Hold.Floor, Tombstone: true})}
	_, _, err = disk.ReadMVCCHistoryReclamation(ctx, reclaim)
	require.ErrorIs(t, err, ErrMVCCHistoryHeld)
	reclaim.DeleteIndex = 11
	require.ErrorIs(t, disk.BeginMVCCHistoryReclamation(ctx, reclaim), ErrMVCCHistoryHeld)
	require.Empty(t, disk.mvccReclamations)
	require.NoError(t, disk.verifyMVCCReclamationAnchor(reclaim))
	var versions int
	require.NoError(t, disk.visitReclaimedVersions(ctx, disk.db, reclaim, func([]byte) error {
		versions++
		return nil
	}))
	require.Equal(t, 2, versions)
	f.check(t, 10, receipt)
}

func TestV4ParticipantPrepareAcrossReclamationRecheck(t *testing.T) {
	ctx := t.Context()
	source := openParticipantFixture(t, "pebble", t.TempDir(), "source")
	key := []byte("b")
	require.NoError(t, source.PutAt(ctx, key, []byte("old"), 1, 0))
	p, e := source.seed(t, "source")
	disk, ok := source.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	_, err := disk.ApplyMVCCHistoryHold(ctx, 9, p.Hold, MVCCHistoryRelease)
	require.NoError(t, err)

	// A previous job reclaimed b in a range that also contains the
	// configuration key. Its released deletion record survives snapshots.
	old := p.Hold
	old.Source.JobID++
	old.Start, old.End, old.PrepareIndex, old.Floor = []byte("!"), []byte("c"), 10, 0
	_, err = disk.ApplyMVCCHistoryHold(ctx, 10, old, MVCCHistoryPrepare)
	require.NoError(t, err)
	old.Floor = p.Hold.Floor
	_, err = disk.ApplyMVCCHistoryHold(ctx, 11, old, MVCCHistoryConfirm)
	require.NoError(t, err)
	fenceParticipantReclamation(t, disk, old, 12)
	reclaim := MVCCHistoryReclamation{Hold: old, Key: key, DeleteIndex: 13, AnchorTS: 1,
		AnchorDigest: MVCCPromotionDigest(MVCCVersion{Key: key, Value: []byte("old"), CommitTS: 1})}
	require.NoError(t, disk.BeginMVCCHistoryReclamation(ctx, reclaim))
	_, err = disk.RecheckMVCCHistoryReclamation(ctx, reclaim, 1)
	require.NoError(t, err)
	require.NoError(t, disk.ReleaseMVCCHistoryReclamation(ctx, 14, reclaim))
	_, err = disk.ApplyMVCCHistoryHold(ctx, 15, old, MVCCHistoryRelease)
	require.NoError(t, err)

	p.Hold.PrepareIndex, p.Hold.Floor = 16, 0
	_, err = disk.ApplyMVCCHistoryHold(ctx, 16, p.Hold, MVCCHistoryPrepare)
	require.NoError(t, err)
	p.Hold.Floor = old.Floor
	_, err = disk.ApplyMVCCHistoryHold(ctx, 17, p.Hold, MVCCHistoryConfirm)
	require.NoError(t, err)
	e.ConfirmedHold, e.Capacity.Applied = p.Hold, 18
	source.putEvidence(t, 18, e)
	restored := openParticipantFixture(t, "pebble", t.TempDir(), "source")
	require.NoError(t, restored.Restore(snapshotReclamation(t, disk)))
	cfg := MigrationConfigurationIndexKey()
	_, err = source.GetAt(ctx, cfg, math.MaxUint64)
	require.NoError(t, err)
	_, err = restored.GetAt(ctx, cfg, math.MaxUint64)
	require.ErrorIs(t, err, ErrMVCCHistoryRangeFence)
	want, err := applyV4ParticipantPrepare(ctx, source, 19, p)
	require.NoError(t, err)
	got, err := applyV4ParticipantPrepare(ctx, restored, 19, p)
	require.NoError(t, err)
	require.Equal(t, want, got)
	restored.check(t, 19, want)
	_, err = restored.GetAt(ctx, cfg, math.MaxUint64)
	require.ErrorIs(t, err, ErrMVCCHistoryRangeFence)
}

func TestV4ParticipantPrepareAfterAnchorReclamation(t *testing.T) {
	ctx := t.Context()
	f := openParticipantFixture(t, "pebble", t.TempDir(), "source")
	key := []byte("p")
	require.NoError(t, f.PutAt(ctx, key, []byte("anchor"), 4, 0))
	p, evidence := f.seed(t, "source")
	disk, ok := f.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	fenceParticipantReclamation(t, disk, p.Hold, 9)
	r := MVCCHistoryReclamation{Hold: p.Hold, Key: key, AnchorTS: 4, DeleteIndex: 10,
		AnchorDigest: MVCCPromotionDigest(MVCCVersion{Key: key, CommitTS: 4, Value: []byte("anchor")})}
	require.NoError(t, disk.BeginMVCCHistoryReclamation(ctx, r))
	// A follower still at the confirmed hold can install the authorized
	// deletion. The resulting image must keep its replicated boundary.
	follower := openParticipantFixture(t, "pebble", t.TempDir(), "source")
	require.NoError(t, follower.PutAt(ctx, key, []byte("anchor"), 4, 0))
	follower.seed(t, "source")
	require.NoError(t, follower.Restore(snapshotReclamation(t, disk)))
	withoutBoundary := openParticipantFixture(t, "pebble", t.TempDir(), "source")
	withoutBoundary.seed(t, "source")
	withoutBoundary.putEvidence(t, 11, evidence)
	require.ErrorIs(t, follower.Restore(bytes.NewReader(participantImage(t, withoutBoundary))), errV4ParticipantEvidence)
	for _, cut := range []uint64{11, 13} {
		evidence.Capacity.Applied = cut
		f.putEvidence(t, cut, evidence)
		restored := openParticipantFixture(t, "pebble", t.TempDir(), "source")
		require.NoError(t, restored.Restore(snapshotReclamation(t, disk)))
		for _, replica := range []participantFixture{f, restored} {
			got, err := applyV4ParticipantPrepare(ctx, replica, cut+1, p)
			require.ErrorIs(t, err, errV4ParticipantEvidence)
			require.Nil(t, got)
			_, err = replica.ReadRaftControlMetadata(ctx, v4ParticipantKey(p.JobID))
			require.ErrorIs(t, err, ErrKeyNotFound)
			index, _, _ := RetirementProgressForTest(t, replica.MVCCStore)
			require.Equal(t, cut, index)
		}
		if cut == 11 {
			_, err := disk.RecheckMVCCHistoryReclamation(ctx, r, 1)
			require.NoError(t, err)
			require.NoError(t, disk.ReleaseMVCCHistoryReclamation(ctx, 12, r))
		}
	}
	err := f.ApplyRaftEntry(ctx, 14, func(tx context.Context) error {
		return f.DeleteRaftControlMetadata(tx, mvccHistoryReclamationKey)
	})
	require.ErrorIs(t, err, ErrStaleMVCCHistoryHold)
	// Reproduce the durable state left by a receipt issued before this fix.
	batch := disk.db.NewBatch()
	require.NoError(t, disk.stageOnlineMetadataBatch(batch, v4ParticipantKey(p.JobID), v4ParticipantReceipt{14, p}))
	require.NoError(t, disk.keys.stageAppliedIndex(batch, 14))
	require.NoError(t, batch.Commit(pebble.Sync))
	require.NoError(t, batch.Close())
	got, err := applyV4ParticipantPrepare(ctx, f, 15, p)
	require.ErrorIs(t, err, errV4ParticipantEvidence)
	require.Nil(t, got)
	empty := openParticipantFixture(t, "pebble", t.TempDir(), "source")
	require.ErrorIs(t, empty.Restore(snapshotReclamation(t, disk)), errV4ParticipantEvidence)
}

// Exercise inherited holds on a pre-activation store, independently of the
// stronger logical history rules that take effect on a V4 restore.
func legacyHoldImage(t *testing.T, f participantFixture) []byte {
	t.Helper()
	memory, ok := f.MVCCStore.(*mvccStore)
	require.True(t, ok)
	key, err := raftbootstrap.PolicyMetadataKey(f.local)
	require.NoError(t, err)
	policy, err := ParseMigrationReaderPolicy(memory.raftControl[string(key)])
	require.NoError(t, err)
	policy.Version = raftbootstrap.PolicyAdoptionVersion
	raw, err := raftbootstrap.MarshalPolicyRecord(policy)
	require.NoError(t, err)
	original := memory.raftControl
	memory.raftControl = maps.Clone(original)
	defer func() { memory.raftControl = original }()
	memory.raftControl[string(key)] = raw
	delete(memory.raftControl, migrationMarker)
	delete(memory.raftControl, migrationDrainInventoryKey)
	delete(memory.raftControl, string(mvccActivationKey))
	return participantImage(t, f)
}

func TestV4ParticipantHeldPhysicalMaintenance(t *testing.T) {
	ctx := t.Context()
	source := openParticipantFixture(t, "memory", "", "source")
	key := []byte("n")
	sha := [32]byte{1}
	require.NoError(t, source.PutAt(ctx, s3keys.ChunkBlobKey(sha), []byte("blob"), 4, 0))
	require.NoError(t, source.PutAt(ctx, key, []byte("anchor"), 4, 0))
	p, _ := source.seed(t, "source")
	for _, prepared := range []bool{false, true} {
		var receipt []byte
		if prepared {
			var err error
			receipt, err = applyV4ParticipantPrepare(ctx, source, 9, p)
			require.NoError(t, err)
		}
		body := legacyHoldImage(t, source)
		for _, backend := range []string{"memory", "pebble"} {
			f := openParticipantFixture(t, backend, t.TempDir(), "source")
			if prepared {
				require.ErrorIs(t, f.Restore(bytes.NewReader(body)), errV4ParticipantEvidence)
				require.NoError(t, f.Restore(bytes.NewReader(participantImage(t, source))))
			} else {
				require.NoError(t, f.Restore(bytes.NewReader(body)))
			}
			checkHeldPhysicalMaintenance(t, f, p, sha)
			got, err := applyV4ParticipantPrepare(ctx, f, 9, p)
			if !prepared {
				require.ErrorIs(t, err, errV4ParticipantEvidence)
				continue
			}
			require.NoError(t, err)
			require.Equal(t, receipt, got)
			f.check(t, 9, got)
		}
	}
}

func checkHeldPhysicalMaintenance(t *testing.T, f participantFixture, p v4ParticipantPrepare, sha [32]byte) {
	t.Helper()
	ctx := t.Context()
	opts := CleanupVersionsOptions{JobID: p.JobID + 1, StartKey: p.ChildStart, EndKey: p.ChildEnd,
		MaxCommitTS: p.Hold.Floor, MaxVersions: 8, AppliedIndex: 10}
	cleaner, ok := f.MVCCStore.(MigrationCleaner)
	require.True(t, ok)
	want := ErrMVCCHistoryHeld
	if disk, ok := f.MVCCStore.(*pebbleStore); ok && disk.usesLogicalMVCCRules() {
		want = ErrLogicalHistoryCommandRequired
	}
	_, err := ReplayCommittedMigrationCleanup(ctx, cleaner, opts)
	require.ErrorIs(t, err, want)
	opts = authorizedCleanupForTest(t, f.MVCCStore, opts)
	_, err = cleaner.CleanupVersions(ctx, opts)
	require.ErrorIs(t, err, want)
	err = f.ApplyRaftEntry(ctx, 10, func(tx context.Context) error {
		_, err := StageRaftEntryMigrationCleanup(tx, opts)
		return err
	})
	require.ErrorIs(t, err, want)
	promoter, ok := f.MVCCStore.(MigrationPromoter)
	require.True(t, ok)
	_, err = promoter.PromoteVersions(ctx, PromoteVersionsOptions{
		StartKey: opts.StartKey, EndKey: opts.EndKey, MaxVersions: 8,
		TargetKey: func([]byte) ([]byte, bool) { return []byte("destination"), true },
	})
	require.ErrorIs(t, err, want)
	blobs, err := NewChunkBlobLocalStore(f.MVCCStore)
	require.NoError(t, err)
	removed, err := blobs.DeleteChunkBlobIfUnchanged(ctx, sha, 4)
	require.ErrorIs(t, err, ErrMVCCHistoryHeld)
	require.False(t, removed)
	require.ErrorIs(t, f.Compact(ctx, 10), ErrMVCCHistoryHeld)
	for key, want := range map[string]string{"n": "anchor", string(s3keys.ChunkBlobKey(sha)): "blob"} {
		got, err := f.GetAt(ctx, []byte(key), p.Hold.Floor)
		require.NoError(t, err)
		require.Equal(t, want, string(got))
	}
}

func participantImage(t *testing.T, f participantFixture) []byte {
	t.Helper()
	snap, err := f.Snapshot()
	require.NoError(t, err)
	var buf bytes.Buffer
	_, err = snap.WriteTo(&buf)
	require.NoError(t, err)
	require.NoError(t, snap.Close())
	return buf.Bytes()
}

func TestV4ParticipantSnapshotCannotDiscardRetainedAnchor(t *testing.T) {
	ctx := t.Context()
	source := openParticipantFixture(t, "memory", "", "source")
	// The floor version is older than the floor. The head alone cannot
	// distinguish an intact snapshot from one produced after legacy cleanup.
	require.NoError(t, source.PutAt(ctx, []byte("n"), []byte("anchor"), 4, 0))
	p, _ := source.seed(t, "source")
	missing := openParticipantFixture(t, "memory", "", "source")
	missing.seed(t, "source")
	unprepared := participantImage(t, source)
	for _, prepared := range []bool{false, true} {
		index := uint64(8)
		var receipt []byte
		if prepared {
			var err error
			index = 9
			receipt, err = applyV4ParticipantPrepare(ctx, source, index, p)
			require.NoError(t, err)
			_, err = applyV4ParticipantPrepare(ctx, missing, index, p)
			require.NoError(t, err)
		}
		valid := participantImage(t, source)
		invalid := participantImage(t, missing)
		for _, backend := range []string{"memory", "pebble"} {
			active := openParticipantFixture(t, backend, t.TempDir(), "source")
			require.NoError(t, active.Restore(bytes.NewReader(valid)))
			require.NoError(t, active.Restore(bytes.NewReader(valid)))
			require.ErrorIs(t, active.Restore(bytes.NewReader(invalid)), errV4ParticipantEvidence)
			if prepared {
				require.ErrorIs(t, active.Restore(bytes.NewReader(unprepared)), errV4ParticipantEvidence)
			}
			active.check(t, index, receipt)
			value, err := active.GetAt(ctx, []byte("n"), p.Hold.Floor)
			require.NoError(t, err)
			require.Equal(t, "anchor", string(value))
		}
	}
}

func TestV4ParticipantSnapshotRetainsCutHistory(t *testing.T) {
	ctx := t.Context()
	key := []byte("o")
	image := func(middle, head, later bool) ([]byte, v4ParticipantPrepare, []byte) {
		f := openParticipantFixture(t, "memory", "", "source")
		require.NoError(t, f.PutAt(ctx, key, []byte("anchor"), 4, 0))
		if middle {
			require.NoError(t, f.DeleteAt(ctx, key, 7))
		}
		if head {
			require.NoError(t, f.PutAt(ctx, key, []byte("head"), 10, 0))
		}
		if later {
			require.NoError(t, f.PutAt(ctx, key, []byte("later"), 21, 0))
		}
		p, _ := f.seed(t, "source")
		receipt, err := applyV4ParticipantPrepare(ctx, f, 9, p)
		require.NoError(t, err)
		return participantImage(t, f), p, receipt
	}
	valid, p, receipt := image(true, true, false)
	noHead, _, _ := image(true, false, false)
	noMiddle, _, _ := image(false, true, false)
	afterCut, _, _ := image(true, true, true)
	for _, backend := range []string{"memory", "pebble"} {
		t.Run(backend, func(t *testing.T) {
			active := openParticipantFixture(t, backend, t.TempDir(), "source")
			require.NoError(t, active.Restore(bytes.NewReader(valid)))
			require.NoError(t, active.Restore(bytes.NewReader(afterCut)))
			for _, invalid := range [][]byte{noHead, noMiddle} {
				require.ErrorIs(t, active.Restore(bytes.NewReader(invalid)), errV4ParticipantEvidence)
			}
			_, err := active.GetAt(ctx, key, 7)
			require.ErrorIs(t, err, ErrKeyNotFound)
			head, err := active.GetAt(ctx, key, p.Cut)
			require.NoError(t, err)
			require.Equal(t, "head", string(head))
			retried, err := applyV4ParticipantPrepare(ctx, active, 10, p)
			require.NoError(t, err)
			require.Equal(t, receipt, retried)
		})
	}
}

func TestV4ParticipantSnapshotRetainsCertifiedBudget(t *testing.T) {
	f := openParticipantFixture(t, "memory", "", "source")
	p, _ := f.seed(t, "source")
	_, err := applyV4ParticipantPrepare(t.Context(), f, 9, p)
	require.NoError(t, err)
	valid := participantImage(t, f)
	memory, ok := f.MVCCStore.(*mvccStore)
	require.True(t, ok)
	raw := memory.raftControl[v4ControlBudgetKey]
	count, used := binary.BigEndian.Uint64(raw), binary.BigEndian.Uint64(raw[v4SequenceBytes:])
	for _, tc := range []struct {
		name     string
		raw      []byte
		baseline bool
	}{
		{"missing", nil, false},
		{"truncated", raw[:8], false},
		{"uncertified", binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, count&^v4CertifiedBudget), used), false},
		{"fewer records", binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, count-1), used), true},
		{"fewer bytes", binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, count), used-1), true},
	} {
		memory.raftControl[v4ControlBudgetKey] = tc.raw
		if tc.raw == nil {
			delete(memory.raftControl, v4ControlBudgetKey)
		}
		invalid := participantImage(t, f)
		for _, backend := range []string{"memory", "pebble"} {
			t.Run(backend+"/"+tc.name, func(t *testing.T) {
				active := openParticipantFixture(t, backend, t.TempDir(), "source")
				if !tc.baseline {
					require.ErrorIs(t, active.Restore(bytes.NewReader(invalid)), errV4ParticipantEvidence)
				}
				require.NoError(t, active.Restore(bytes.NewReader(valid)))
				require.ErrorIs(t, active.Restore(bytes.NewReader(invalid)), errV4ParticipantEvidence)
				got, err := active.ReadRaftControlMetadata(t.Context(), []byte(v4ControlBudgetKey))
				require.NoError(t, err)
				require.Equal(t, raw, got)
			})
		}
	}
}

func TestV4ParticipantInheritedHoldRelease(t *testing.T) {
	source := openParticipantFixture(t, "memory", "", "source")
	p, _ := source.seed(t, "source")
	for _, prepared := range []bool{false, true} {
		if prepared {
			_, err := applyV4ParticipantPrepare(t.Context(), source, 9, p)
			require.NoError(t, err)
		}
		f := openParticipantFixture(t, "pebble", t.TempDir(), "source")
		if prepared {
			require.NoError(t, f.Restore(bytes.NewReader(participantImage(t, source))))
		} else {
			require.NoError(t, f.Restore(bytes.NewReader(legacyHoldImage(t, source))))
		}
		disk, ok := f.MVCCStore.(*pebbleStore)
		require.True(t, ok)
		require.Equal(t, prepared, disk.usesLogicalMVCCRules())
		mismatch := p.Hold
		mismatch.Floor++
		_, err := disk.ApplyMVCCHistoryHold(t.Context(), 10, mismatch, MVCCHistoryRelease)
		require.ErrorIs(t, err, ErrStaleMVCCHistoryHold)
		_, err = disk.ApplyMVCCHistoryHold(t.Context(), 8, p.Hold, MVCCHistoryRelease)
		require.ErrorIs(t, err, ErrStaleMVCCHistoryHold)
		_, err = disk.ApplyMVCCHistoryHold(t.Context(), 10, p.Hold, MVCCHistoryRelease)
		if prepared {
			require.ErrorIs(t, err, ErrMVCCHistoryHeld)
			require.ErrorIs(t, disk.Compact(t.Context(), 10), ErrMVCCHistoryHeld)
			continue
		}
		require.NoError(t, err)
		_, _, held, err := disk.ReadMVCCHistoryHold(t.Context())
		require.NoError(t, err)
		require.False(t, held)
		require.NoError(t, disk.Compact(t.Context(), 10))
	}
}

func TestV4ParticipantSnapshotRequiresIntactHold(t *testing.T) {
	source := openParticipantFixture(t, "memory", "", "source")
	p, _ := source.seed(t, "source")
	_, err := applyV4ParticipantPrepare(t.Context(), source, 9, p)
	require.NoError(t, err)
	// Model an inconsistent older image with an orphaned receipt.
	source.setMemoryHold(t, 10, p.Hold, true)
	image := participantImage(t, source)
	for _, backend := range []string{"memory", "pebble"} {
		active := openParticipantFixture(t, backend, t.TempDir(), "source")
		require.ErrorIs(t, active.Restore(bytes.NewReader(image)), errV4ParticipantEvidence)
		_, err := active.ReadRaftControlMetadata(t.Context(), v4ParticipantKey(p.JobID))
		require.ErrorIs(t, err, ErrKeyNotFound)
	}
}

func TestV4ParticipantPrepareSourceCaptureCut(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		for _, capture := range []uint64{6, 7, 100} {
			t.Run(backend+"/"+strconv.FormatUint(capture, 10), func(t *testing.T) {
				f := openParticipantFixture(t, backend, t.TempDir(), "source")
				p, _ := f.seedCapture(t, "source", capture)
				got, err := applyV4ParticipantPrepare(t.Context(), f, 9, p)
				require.ErrorIs(t, err, errV4ParticipantEvidence)
				require.Nil(t, got)
				f.check(t, 8, nil)
			})
		}
		t.Run(backend+"/target-independent-log", func(t *testing.T) {
			f := openParticipantFixture(t, backend, t.TempDir(), "target")
			p, _ := f.seedCapture(t, "target", 100)
			receipt, err := applyV4ParticipantPrepare(t.Context(), f, 9, p)
			require.NoError(t, err)
			f.check(t, 9, receipt)
		})
	}
}

type participantReadFailure struct {
	participantFixture
	configurationErr, holdErr error
}

func (f participantReadFailure) GetAt(ctx context.Context, key []byte, ts uint64) ([]byte, error) {
	if f.configurationErr != nil && bytes.Equal(key, MigrationConfigurationIndexKey()) {
		return nil, f.configurationErr
	}
	return f.participantFixture.GetAt(ctx, key, ts)
}

func (f participantReadFailure) ReadMVCCHistoryHold(ctx context.Context) (MVCCHistoryHold, MVCCHistoryWatermarks, bool, error) {
	if f.holdErr != nil {
		return MVCCHistoryHold{}, MVCCHistoryWatermarks{}, false, f.holdErr
	}
	return f.participantFixture.ReadMVCCHistoryHold(ctx)
}

func TestV4ParticipantPrepareReadFailure(t *testing.T) {
	fault := errors.New("injected replica read failure")
	for _, backend := range []string{"memory", "pebble"} {
		t.Run(backend, func(t *testing.T) {
			f := openParticipantFixture(t, backend, t.TempDir(), "source")
			p, _ := f.seed(t, "source")
			for _, tc := range []struct {
				name string
				st   participantReadFailure
			}{
				{"configuration", participantReadFailure{participantFixture: f, configurationErr: fault}},
				{"hold", participantReadFailure{participantFixture: f, holdErr: fault}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					got, err := applyV4ParticipantPrepare(t.Context(), tc.st, 9, p)
					require.ErrorIs(t, err, fault)
					require.NotErrorIs(t, err, errV4ParticipantEvidence)
					require.Nil(t, got)
					f.check(t, 8, nil)
				})
			}
			got, err := applyV4ParticipantPrepare(t.Context(), f, 9, p)
			require.NoError(t, err)
			f.check(t, 9, got)
		})
	}
}

func TestV4ParticipantPrepareSyncFailure(t *testing.T) {
	dir := t.TempDir()
	f := openParticipantFixture(t, "pebble", dir, "source")
	p, _ := f.seed(t, "source")
	DisableRetirementWALForTest(t, f.MVCCStore, dir)
	got, err := applyV4ParticipantPrepare(t.Context(), f, 9, p)
	require.ErrorContains(t, err, "WAL disabled")
	require.Nil(t, got)
	f.check(t, 8, nil)
}

func TestV4ParticipantPreparePolicyAppliedBoundary(t *testing.T) {
	const applied = 10
	for _, backend := range []string{"memory", "pebble"} {
		for _, tc := range []struct {
			name     string
			reserved uint64
			outcome  raftbootstrap.MembershipTerminalOutcome
			accept   bool
			previous uint64
		}{
			{"aborted before activation", 2, raftbootstrap.MembershipAborted, false, 0},
			{"aborted at activation", 3, raftbootstrap.MembershipAborted, false, 0},
			{"future terminal", applied + 1, raftbootstrap.MembershipAborted, false, 0},
			{"terminal at cut", applied, raftbootstrap.MembershipAborted, false, 0},
			{"completed with old configuration", 7, raftbootstrap.MembershipCompleted, false, 0},
			{"aborted with old configuration", 7, raftbootstrap.MembershipAborted, true, 0},
			{"overlapping aborts", 5, raftbootstrap.MembershipAborted, false, 4},
			{"separate aborts", 6, raftbootstrap.MembershipAborted, true, 4},
			{"activation generation", 0, 0, false, 0},
		} {
			t.Run(backend+"/"+tc.name, func(t *testing.T) {
				ctx := t.Context()
				f := openParticipantFixture(t, backend, t.TempDir(), "source")
				p, e := f.seed(t, "source")
				e.Capacity.Applied = applied
				f.putEvidence(t, applied-1, e)
				key, err := raftbootstrap.PolicyMetadataKey(f.local)
				require.NoError(t, err)
				raw, err := f.ReadRaftControlMetadata(ctx, key)
				require.NoError(t, err)
				policy, err := ParseMigrationReaderPolicy(raw)
				require.NoError(t, err)
				policy.Generation = 3
				if tc.reserved != 0 {
					policy.TerminalOperations = []raftbootstrap.TerminalMembershipOperation{{
						ID:      raftbootstrap.ReservationID{ReserveIndex: tc.reserved, OperationID: raftbootstrap.OperationID{1}},
						Outcome: tc.outcome, Member: 2,
					}}
				} else {
					policy.ActivationIndex = applied
				}
				if tc.previous != 0 {
					policy.Generation += 2
					policy.TerminalOperations = append(policy.TerminalOperations, raftbootstrap.TerminalMembershipOperation{
						ID:      raftbootstrap.ReservationID{ReserveIndex: tc.previous, OperationID: raftbootstrap.OperationID{2}},
						Outcome: raftbootstrap.MembershipAborted, Member: 2,
					})
				}
				f.putPolicyRecord(t, applied, policy)
				got, err := applyV4ParticipantPrepare(ctx, f, applied+1, p)
				if tc.accept {
					require.NoError(t, err)
					require.NotEmpty(t, got)
					f.check(t, applied+1, got)
					return
				}
				require.ErrorIs(t, err, errV4ParticipantEvidence)
				require.Nil(t, got)
				f.check(t, applied, nil)
			})
		}
	}
}

func TestV4ParticipantPrepareSnapshotCount(t *testing.T) {
	f := openParticipantFixture(t, "memory", t.TempDir(), "source")
	p, e := f.seed(t, "source")
	e.Capacity.Applied = 9
	e.Capacity.Members[1] = v4ControlUsage{maxSnapshotVersionCount, 64 << 20}
	f.putEvidence(t, 9, e)
	memory, ok := f.MVCCStore.(*mvccStore)
	require.True(t, ok)
	rows := memory.raftControl
	for i := 0; len(rows) < maxSnapshotVersionCount; i++ {
		rows[strconv.Itoa(i)] = nil
	}
	got, err := applyV4ParticipantPrepare(t.Context(), f, 10, p)
	require.ErrorIs(t, err, ErrInvalidExportBudget)
	require.Nil(t, got)
	f.check(t, 9, nil)
	delete(rows, "0")
	delete(rows, "1") // make room for both receipt and ledger
	e.Capacity.Applied = 10
	e.Capacity.Members[1] = v4ControlUsage{maxSnapshotVersionCount - 2, 64 << 20}
	f.putEvidence(t, 10, e)
	got, err = applyV4ParticipantPrepare(t.Context(), f, 11, p)
	require.NoError(t, err)
	require.Len(t, rows, maxSnapshotVersionCount)
	f.check(t, 11, got)
	retry, err := applyV4ParticipantPrepare(t.Context(), f, 12, p)
	require.NoError(t, err)
	require.Equal(t, got, retry)
}

func TestV4ParticipantPrepareRequiresReservedCapacity(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		t.Run(backend, func(t *testing.T) {
			f := openParticipantFixture(t, backend, t.TempDir(), "source")
			p, e := f.seed(t, "source")
			got, err := applyV4ParticipantPrepare(t.Context(), f, 10, p)
			require.ErrorIs(t, err, ErrInvalidExportBudget)
			require.Nil(t, got)
			f.check(t, 8, nil)
			for i, test := range []struct {
				name   string
				change func(*v4ParticipantCapacity)
			}{
				{"missing", func(c *v4ParticipantCapacity) { *c = v4ParticipantCapacity{} }},
				{"stale cut", func(c *v4ParticipantCapacity) { c.Applied-- }},
				{"different roster", func(c *v4ParticipantCapacity) { c.Roster[0]++ }},
				{"missing learner", func(c *v4ParticipantCapacity) { delete(c.Members, 2) }},
				{"wrong learner", func(c *v4ParticipantCapacity) { c.Members[3] = c.Members[2]; delete(c.Members, 2) }},
				{"oversized", func(c *v4ParticipantCapacity) { c.Members[2] = v4ControlUsage{2, math.MaxInt64} }},
			} {
				t.Run(test.name, func(t *testing.T) {
					cut := uint64(i + 9)
					e.Capacity = v4ParticipantCapacity{cut, e.ConfirmedRoster, map[uint64]v4ControlUsage{
						1: {16, 32 << 10}, 2: {16, 32 << 10},
					}}
					test.change(&e.Capacity)
					f.putEvidence(t, cut, e)
					got, err := applyV4ParticipantPrepare(t.Context(), f, cut+1, p)
					require.ErrorIs(t, err, ErrInvalidExportBudget)
					require.Nil(t, got)
					f.check(t, cut, nil)
					_, err = f.ReadRaftControlMetadata(t.Context(), []byte(v4ControlBudgetKey))
					require.ErrorIs(t, err, ErrKeyNotFound)
				})
			}
		})
	}
}

type participantKeyContext struct {
	context.Context
	change func()
}

func (c participantKeyContext) Err() error {
	c.change()
	return c.Context.Err()
}

func TestParticipantControlMutationOwnsKey(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		t.Run(backend, func(t *testing.T) {
			f := openParticipantFixture(t, backend, t.TempDir(), "source")
			p, _ := f.seed(t, "source")
			ctx := t.Context()
			receipt, err := applyV4ParticipantPrepare(ctx, f, 9, p)
			require.NoError(t, err)
			index := uint64(9)
			for _, protected := range [][]byte{v4ParticipantKey(p.JobID), mvccHistoryHoldKey, []byte(v4ControlBudgetKey)} {
				want, err := f.ReadRaftControlMetadata(ctx, protected)
				require.NoError(t, err)
				original := bytes.Repeat([]byte("k"), len(protected))
				for _, remove := range []bool{false, true} {
					index++
					callerKey := bytes.Clone(original)
					require.NoError(t, f.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
						tx = participantKeyContext{tx, func() { copy(callerKey, protected) }}
						if remove {
							return f.DeleteRaftControlMetadata(tx, callerKey)
						}
						return f.StageRaftControlMetadata(tx, callerKey, []byte("test"))
					}))
					require.Equal(t, protected, callerKey)
					got, err := f.ReadRaftControlMetadata(ctx, protected)
					require.NoError(t, err)
					require.Equal(t, want, got)
					got, err = f.ReadRaftControlMetadata(ctx, original)
					if remove {
						require.ErrorIs(t, err, ErrKeyNotFound)
					} else {
						require.NoError(t, err)
						require.Equal(t, []byte("test"), got)
					}
				}
			}
			f.check(t, index, receipt)
		})
	}
}

func TestV4ParticipantPrepareSnapshotBytes(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		t.Run(backend, func(t *testing.T) {
			var replicas []participantFixture
			var p v4ParticipantPrepare
			ctx := t.Context()
			key := []byte(v4ControlBudgetKey)
			for _, size := range []int{128, 24 << 10} {
				f := openParticipantFixture(t, backend, t.TempDir(), "source")
				var e v4ParticipantEvidence
				p, e = f.seed(t, "source")
				e.Capacity.Applied = 9
				local := binary.BigEndian.AppendUint64(append([]byte("J/activation-prepared/"), f.local.Cluster[:]...), f.local.Group)
				require.NoError(t, f.ApplyRaftControlMetadata(ctx, func(tx context.Context) error {
					return f.StageRaftControlMetadata(tx, local, make([]byte, size))
				}))
				f.putEvidence(t, 9, e)
				require.NoError(t, f.ApplyRaftEntry(ctx, 9, func(tx context.Context) error {
					b, err := v4AdmissionBudget(tx, f.RaftControlMetadataStore, true)
					if err != nil {
						return err
					}
					return b.stage(tx, f.RaftControlMetadataStore)
				}))
				replicas = append(replicas, f)
			}
			receipt, err := json.Marshal(v4ParticipantReceipt{10, p})
			require.NoError(t, err)
			old := maxSnapshotValueSize
			defer func() { maxSnapshotValueSize = old }()
			limit := (32 << 10) + 3*v4ControlFieldPairBytes + len(key) + v4ControlBudgetBytes + len(v4ParticipantKey(p.JobID)) + len(receipt)
			wantLedger := binary.BigEndian.AppendUint64(nil, v4CertifiedBudget|18)
			wantLedger = binary.BigEndian.AppendUint64(wantLedger, uint64(limit-v4ControlFieldPairBytes))
			for _, f := range replicas {
				initial, err := f.ReadRaftControlMetadata(ctx, key)
				require.NoError(t, err)
				// At 16 KiB only the smaller local image would admit the
				// entry. At limit-1 the certified reservation misses by one.
				for _, insufficient := range []int{16 << 10, limit - 1} {
					maxSnapshotValueSize = insufficient
					got, err := applyV4ParticipantPrepare(ctx, f, 10, p)
					require.ErrorIs(t, err, ErrInvalidExportBudget)
					require.Nil(t, got)
					f.check(t, 9, nil)
					ledger, err := f.ReadRaftControlMetadata(ctx, key)
					require.NoError(t, err)
					require.Equal(t, initial, ledger)
				}
				maxSnapshotValueSize = limit
				got, err := applyV4ParticipantPrepare(ctx, f, 10, p)
				require.NoError(t, err)
				require.Equal(t, receipt, got)
				ledger, err := f.ReadRaftControlMetadata(ctx, key)
				require.NoError(t, err)
				require.Equal(t, wantLedger, ledger)
				require.ErrorIs(t, f.ApplyRaftControlMetadata(ctx, func(tx context.Context) error {
					return f.DeleteRaftControlMetadata(tx, key)
				}), ErrInvalidExportBudget)
				require.ErrorIs(t, f.ApplyRaftEntry(ctx, 11, func(tx context.Context) error {
					return f.StageRaftControlMetadata(tx, key, initial)
				}), ErrInvalidExportBudget)
				snapshot, err := f.Snapshot()
				require.NoError(t, err)
				var buf bytes.Buffer
				_, err = snapshot.WriteTo(&buf)
				require.NoError(t, err)
				require.NoError(t, snapshot.Close())
				recovered := openParticipantFixture(t, backend, t.TempDir(), "source")
				require.NoError(t, recovered.Restore(&buf))
				recovered.check(t, 10, receipt)
				require.NoError(t, recovered.ApplyRaftEntry(ctx, 11, func(tx context.Context) error {
					// Both page appends and stream creation/seals must retain the
					// remote member's reservation even on the smaller replica.
					for _, refresh := range []bool{false, true} {
						b, err := v4AdmissionBudget(tx, recovered.RaftControlMetadataStore, refresh)
						require.NoError(t, err)
						require.True(t, b.certified)
						require.Zero(t, b.remainingBytes)
						b.add(1, 1)
						require.ErrorIs(t, b.err(), ErrInvalidExportBudget)
					}
					return nil
				}))
			}
		})
	}
}

func TestV4ParticipantPrepareReadWaitsForWAL(t *testing.T) {
	dir := t.TempDir()
	f := openParticipantFixture(t, "pebble", dir, "source")
	p, _ := f.seed(t, "source")
	s, ok := f.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	require.NoError(t, s.db.Close())
	gate := &controlSyncFS{FS: vfs.Default, entered: make(chan struct{}), release: make(chan struct{})}
	var err error
	s.db, err = pebble.Open(dir, &pebble.Options{FS: gate})
	require.NoError(t, err)
	s.fsmApplyWriteOpts = pebble.NoSync
	gate.armed.Store(true)
	release := sync.OnceFunc(func() { close(gate.release) })
	defer release()
	type result struct {
		raw []byte
		err error
	}
	ctx := t.Context()
	ack, read := make(chan result, 1), make(chan result, 1)
	go func() {
		raw, err := applyV4ParticipantPrepare(ctx, f, 9, p)
		ack <- result{raw, err}
	}()
	select {
	case <-gate.entered:
	case r := <-ack:
		t.Fatalf("prepare finished before WAL sync: %v", r.err)
	case <-time.After(5 * time.Second):
		t.Fatal("prepare did not reach WAL sync")
	}
	var started sync.WaitGroup
	started.Add(3)
	go func() {
		started.Done()
		raw, err := f.ReadRaftControlMetadata(ctx, v4ParticipantKey(p.JobID))
		read <- result{raw, err}
	}()
	type probeResult struct {
		found bool
		err   error
	}
	probe := make(chan probeResult, 1)
	go func() {
		started.Done()
		found, err := s.HasRaftControlMetadataPrefix(ctx, []byte(v4ParticipantPrefix))
		probe <- probeResult{found, err}
	}()
	type snapshotResult struct {
		pin Snapshot
		err error
	}
	snapshot := make(chan snapshotResult, 1)
	go func() {
		started.Done()
		pin, err := f.Snapshot()
		snapshot <- snapshotResult{pin, err}
	}()
	started.Wait()
	select {
	case <-ack:
		t.Fatal("prepare acknowledged during WAL sync")
	case <-read:
		t.Fatal("receipt read finished during WAL sync")
	case <-probe:
		t.Fatal("prefix probe finished during WAL sync")
	case early := <-snapshot:
		if early.pin != nil {
			require.NoError(t, early.pin.Close())
		}
		t.Fatal("snapshot pinned during WAL sync")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	a, r := waitParticipantResult(t, ack), waitParticipantResult(t, read)
	require.NoError(t, a.err)
	require.NoError(t, r.err)
	require.NotEmpty(t, a.raw)
	require.Equal(t, a.raw, r.raw)
	pr := waitParticipantResult(t, probe)
	require.NoError(t, pr.err)
	require.True(t, pr.found)
	image := waitParticipantResult(t, snapshot)
	require.NoError(t, image.err)
	var buf bytes.Buffer
	_, err = image.pin.WriteTo(&buf)
	require.NoError(t, errors.Join(err, image.pin.Close()))
	recovered := openParticipantFixture(t, "pebble", t.TempDir(), "source")
	require.NoError(t, recovered.Restore(&buf))
	recovered.check(t, 9, a.raw)
}

func waitParticipantResult[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("participant operation timed out")
		var zero T
		return zero
	}
}

func TestV4ParticipantConcurrentPrepare(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		t.Run(backend, func(t *testing.T) {
			f := openParticipantFixture(t, backend, t.TempDir(), "source")
			p, _ := f.seed(t, "source")
			want, err := json.Marshal(v4ParticipantReceipt{9, p})
			require.NoError(t, err)
			const callers = 8
			start := make(chan struct{})
			done := make(chan error, callers)
			ctx := t.Context()
			for range callers {
				go func() {
					<-start
					got, err := applyV4ParticipantPrepare(ctx, f, 9, p)
					if err == nil && !bytes.Equal(want, got) {
						err = errors.New("concurrent prepare returned a different receipt")
					}
					done <- err
				}()
			}
			close(start)
			for range callers {
				require.NoError(t, waitParticipantResult(t, done))
			}
			f.check(t, 9, want)
		})
	}
}

// Abort after staging, before the backend publishes. Memory has no WAL.
type canceledParticipantEntry struct{ participantFixture }

func (f canceledParticipantEntry) ApplyRaftEntry(ctx context.Context, index uint64, fn func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	return f.participantFixture.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
		err := fn(tx)
		cancel()
		return err
	})
}

func TestV4ParticipantPrepareAbort(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		t.Run(backend, func(t *testing.T) {
			f := openParticipantFixture(t, backend, t.TempDir(), "source")
			p, _ := f.seed(t, "source")
			got, err := applyV4ParticipantPrepare(t.Context(), canceledParticipantEntry{f}, 9, p)
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, got)
			f.check(t, 8, nil)
		})
	}
}

func TestV4ParticipantPrepareCannotRetireSource(t *testing.T) {
	for _, backend := range []string{"memory", "pebble"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			f := openParticipantFixture(t, backend, t.TempDir(), "source")
			p, _ := f.seed(t, "source")
			receipt, err := applyV4ParticipantPrepare(ctx, f, 9, p)
			require.NoError(t, err)
			st := ownershipStore(t, f.MVCCStore)
			require.NoError(t, st.ClearMigrationStateWithOwnership(ctx, MigrationOwnershipState{
				JobID: p.JobID, LocalGroupID: p.Source.Group, OwnerGroupID: p.Target.Group, Role: MigrationNonOwner,
				RouteID: p.ChildRouteID, ParentRouteID: p.ParentRouteID, RouteStart: p.ChildStart, RouteEnd: p.ChildEnd,
				CatalogVersion: p.CatalogVersion + 1, ConfigurationIndex: p.ConfigurationIndex, WriteFloorKnown: true,
				MinWriteTSExclusive: p.Cut, Generation: p.OwnershipGeneration, DescriptorHash: p.ChildHash[:],
			}, 10))
			view, err := st.MigrationServingState(ctx)
			require.NoError(t, err)
			require.Len(t, view.Ownership, 1)
			require.True(t, MigrationOwnershipEvidenceValid(view.Ownership[0]))
			digest := sha256.Sum256(receipt)
			frame, err := proto.Marshal(&pb.MigrationV4RetireSourceBracketRequest{
				SourceGroupId: p.Source.Group, SourceLineage: p.Hold.Source.Lineage[:], JobId: p.JobID, BracketId: 1,
				ActivationDigest: p.Activation.EntryDigest[:], ManifestDigest: p.Manifest[:], HeaderDigest: p.ChildHash[:], ReceiptDigest: digest[:],
			})
			require.NoError(t, err)
			ref, err := migrationwire.DecodeRetirementReference(frame)
			require.NoError(t, err)
			applied, _, _ := RetirementProgressForTest(t, f.MVCCStore)
			err = f.ApplyRaftEntry(ctx, 11, func(tx context.Context) error {
				_, _, err := StageV4SourceRetirement(tx, 11, p.Source.Group, ref)
				return err
			})
			// Even the test build's resolver requires an independent decision.
			require.ErrorIs(t, err, ErrKeyNotFound)
			f.check(t, applied, receipt)
		})
	}
}

// Pebble treats a WAL Sync error as fatal. After a process exit an unsynced
// write may survive. Recovery must find either the prior cut or the complete
// prepare at its index, and retry must produce the original receipt.
func TestV4ParticipantPrepareWALSyncError(t *testing.T) {
	const childDir = "ELASTICKV_TEST_PARTICIPANT_SYNC_DIR"
	const failure = "injected participant WAL sync failure"
	if dir := os.Getenv(childDir); dir != "" {
		f := openParticipantFixture(t, "pebble", dir, "source")
		p, _ := f.seed(t, "source")
		s, ok := f.MVCCStore.(*pebbleStore)
		require.True(t, ok)
		require.NoError(t, s.db.Close())
		var armed atomic.Bool
		fs := errorfs.Wrap(vfs.Default, errorfs.InjectorFunc(func(op errorfs.Op) error {
			if armed.Load() && strings.HasSuffix(op.Path, ".log") && (op.Kind == errorfs.OpFileSync || op.Kind == errorfs.OpFileSyncData) {
				return errors.New(failure)
			}
			return nil
		}))
		var err error
		s.db, err = pebble.Open(dir, &pebble.Options{FS: fs})
		require.NoError(t, err)
		s.fsmApplyWriteOpts = pebble.NoSync
		armed.Store(true)
		receipt, err := applyV4ParticipantPrepare(t.Context(), f, 9, p)
		t.Fatalf("prepare returned after injected Sync: receipt=%x err=%v", receipt, err)
	}
	dir := t.TempDir()
	binary, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), binary, "-test.run=^TestV4ParticipantPrepareWALSyncError$")
	cmd.Env = append(os.Environ(), childDir+"="+dir)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit)
	require.Contains(t, string(output), failure)
	require.NotContains(t, string(output), "prepare returned after injected Sync")
	f := openParticipantFixture(t, "pebble", dir, "source")
	e, err := f.readV4ParticipantEvidence(t.Context(), 11)
	require.NoError(t, err)
	p := v4ParticipantPrepare{e.Fence, "source", e.Configuration.Index, e.ConfirmedRoster, e.Activation, e.ConfirmedHold, 0}
	want, err := json.Marshal(v4ParticipantReceipt{9, p})
	require.NoError(t, err)
	index, _, _ := RetirementProgressForTest(t, f.MVCCStore)
	if index == 8 {
		f.check(t, 8, nil)
	} else {
		f.check(t, 9, want)
	}
	got, err := applyV4ParticipantPrepare(t.Context(), f, 9, p)
	require.NoError(t, err)
	require.Equal(t, want, got)
	f.check(t, 9, want)
}
