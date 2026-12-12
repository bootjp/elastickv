package encryptionwiring

import (
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/raftengine"
	etcdraftengine "github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// TestRunWriterRegistration_VerifyCommittedClosesBarrier pins codex
// P2 #6: when the registration is already durably committed (e.g. a
// prior attempt timed out but Raft applied it), the verify-before-
// propose check closes the barrier without needing a successful
// propose — so it never reaches proposeWriterRegistration (nil
// coordinator/engine are safe here precisely because verify short-
// circuits first).
func TestRunWriterRegistration_VerifyCommittedClosesBarrier(t *testing.T) {
	t.Parallel()
	barrier := make(chan struct{})
	verify := func() (bool, error) { return true, nil } // already committed
	// A cache with the storage DEK active so Registered() is meaningful;
	// releaseBarrier (via the verify path) must MarkRegistered it.
	cache := encryption.NewStateCache()
	sc := &encryption.Sidecar{Version: encryption.SidecarVersion, StorageEnvelopeActive: true}
	sc.Active.Storage = testRegDEKID
	cache.RefreshFromSidecar(sc)
	done := make(chan struct{})
	go func() {
		runWriterRegistration(context.Background(), nil, nil, cache, testRegDEKID, nil,
			RegistrationRequest(testRegDEKID, 1, 3), barrier, verify)
		close(done)
	}()
	select {
	case <-barrier:
	case <-time.After(2 * time.Second):
		t.Fatal("barrier not closed when registration already committed (verify path)")
	}
	<-done
	// The verify-before-propose close site must seed the Stage 7a-2
	// direct-path gate, not only the propose-success site (claude P1).
	if !cache.Registered() {
		t.Error("verify-committed path closed the barrier but did not MarkRegistered (Registered() = false)")
	}
}

func TestWriterRegistrationRejectsInvalidEvidence(t *testing.T) {
	const dekID, nodeID, epoch = 3, 0x10007, 7
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{"truncated", []byte{1}},
		{"inverted equal epoch", encryption.EncodeRegistryValue(encryption.RegistryValue{
			FullNodeID: nodeID, FirstSeenLocalEpoch: epoch + 1, LastSeenLocalEpoch: epoch,
		})},
		{"collision", encryption.EncodeRegistryValue(encryption.RegistryValue{FullNodeID: nodeID + 0x10000, LastSeenLocalEpoch: epoch})},
		{"future epoch", encryption.EncodeRegistryValue(encryption.RegistryValue{FullNodeID: nodeID, LastSeenLocalEpoch: epoch + 1})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg, err := store.WriterRegistryFor(newRegistrationTestStore(t))
			require.NoError(t, err)
			require.NoError(t, reg.SetRegistryRow(encryption.RegistryKey(dekID, encryption.NodeID16(nodeID)), tc.raw))
			cache := wiringFor(t, dekID, true, epoch).Cache
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			barrier := make(chan struct{})
			verify := func() (bool, error) {
				registered, readErr := registrationCommittedAtEpoch(reg, dekID, nodeID, epoch)
				cancel() // Stop after this attempt.
				return registered, readErr
			}
			propose := func(context.Context, *kv.ShardedCoordinator, raftengine.Proposer, *kv.GRPCConnCache, []byte, *pb.RegisterEncryptionWriterRequest) error {
				t.Fatal("proposed with invalid evidence")
				return nil
			}
			runWriterRegistrationWithProposer(ctx, nil, nil, cache, dekID, nil,
				RegistrationRequest(dekID, nodeID, epoch), barrier, verify, propose)
			require.False(t, cache.Registered())
			select {
			case <-barrier:
				t.Fatal("invalid evidence released the barrier")
			default:
			}
		})
	}
}

func TestWriterRegistrationRetriesReadBeforeProposing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const dekID, nodeID, epoch = 3, 0x10007, 7
		cache := wiringFor(t, dekID, true, epoch).Cache
		barrier := make(chan struct{})
		reads, proposals := 0, 0
		verify := func() (bool, error) {
			reads++
			if reads == 1 {
				return false, errors.New("registry temporarily unavailable")
			}
			return false, nil
		}
		propose := func(context.Context, *kv.ShardedCoordinator, raftengine.Proposer, *kv.GRPCConnCache, []byte, *pb.RegisterEncryptionWriterRequest) error {
			require.Equal(t, 2, reads)
			require.False(t, cache.Registered())
			proposals++
			return nil
		}
		runWriterRegistrationWithProposer(t.Context(), nil, nil, cache, dekID, nil,
			RegistrationRequest(dekID, nodeID, epoch), barrier, verify, propose)
		require.Equal(t, 1, proposals)
		require.True(t, cache.Registered())
		select {
		case <-barrier:
		default:
			t.Fatal("successful registration did not release the barrier")
		}
	})
}

// The callback has observed predecessor evidence (or received a proposal ACK)
// but has not yet marked the gate when the selected registry is published.
func TestSnapshotStorageRegistrationSupersedesDelayedCompletion(t *testing.T) {
	for _, verified := range []bool{false, true} {
		name := "proposal"
		if verified {
			name = "verified row"
		}
		t.Run(name, func(t *testing.T) {
			const storageKey, nodeID, epoch = 3, 0x10007, 7
			selectedStore := newRegistrationTestStore(t)
			selected, err := store.WriterRegistryFor(selectedStore)
			require.NoError(t, err)
			path := writeActiveStorageSidecar(t, epoch)
			w := WriteWiring{Epoch: epoch, Cache: encryption.NewStateCache(), RaftEnvelope: &RaftEnvelopeRuntime{FullNodeID: nodeID}}
			live, err := encryption.NewApplier(selected, ApplierOptionsFor(wiringFakeKEK{}, encryption.NewKeystore(), path, w)...)
			require.NoError(t, err)
			candidate, seal, err := live.SnapshotCandidate(selected, filepath.Join(t.TempDir(), "keys.json"), 1, 0, encryption.SnapshotCheckpoint{})
			require.NoError(t, err)
			prepared, publish, err := seal()
			require.NoError(t, err)
			require.Nil(t, prepared, "the sidecar and storage DEK are unchanged")
			w.Cache.MarkRegistered(storageKey)
			update, err := live.PrepareSnapshotRaftWrap(candidate, selected)
			require.NoError(t, err)
			require.True(t, w.Cache.Registered(), "preflight must leave the live gate alone")

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ready, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			barrier := make(chan struct{})
			pause := func() { close(ready); <-resume }
			verify := func() (bool, error) {
				if verified {
					pause()
				}
				return verified, nil
			}
			propose := func(context.Context, *kv.ShardedCoordinator, raftengine.Proposer, *kv.GRPCConnCache, []byte, *pb.RegisterEncryptionWriterRequest) error {
				pause()
				return nil
			}
			go func() {
				defer close(done)
				runWriterRegistrationWithProposer(ctx, nil, nil, w.Cache, storageKey, nil,
					RegistrationRequest(storageKey, nodeID, epoch), barrier, verify, propose)
			}()
			<-ready
			err = publish(update)
			cancel() // finish this attempt without issuing a fresh one
			close(resume)
			<-done
			require.NoError(t, err)
			require.False(t, w.Cache.Registered())
			select {
			case <-barrier:
				t.Fatal("predecessor evidence released the first-write barrier")
			default:
			}

			preSeedRegistryRow(t, selectedStore, storageKey, nodeID, epoch)
			update, err = live.PrepareSnapshotRaftWrap(candidate, selected)
			require.NoError(t, err)
			require.False(t, w.Cache.Registered())
			require.NoError(t, publish(update))
			require.True(t, w.Cache.Registered(), "the exact selected row opens the gate")
		})
	}
}

func TestSecondarySnapshotDoesNotPublishStorageRegistration(t *testing.T) {
	for _, test := range []struct {
		name       string
		registered bool
		selected   bool
	}{
		{name: "missing secondary row", registered: true},
		{name: "secondary row cannot authorize default group", selected: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			const storageKey, nodeID, epoch = 3, 0x10007, 7
			st := newRegistrationTestStore(t)
			registry, err := store.WriterRegistryFor(st)
			require.NoError(t, err)
			if test.selected {
				preSeedRegistryRow(t, st, storageKey, nodeID, epoch)
			}
			cache := encryption.NewStateCache()
			w := WriteWiring{Epoch: epoch, Cache: cache, RaftEnvelope: &RaftEnvelopeRuntime{FullNodeID: nodeID}}
			opts := append(ApplierOptionsFor(wiringFakeKEK{}, encryption.NewKeystore(), writeActiveStorageSidecar(t, epoch), w),
				encryption.WithSnapshotRegistrationAuthority(false))
			live, err := encryption.NewApplier(registry, opts...)
			require.NoError(t, err)
			if test.registered {
				cache.MarkRegistered(storageKey)
			}
			generation := cache.RegistrationGeneration()
			guard := live.LockSnapshotGeneration()
			defer guard.Release()
			candidate, seal, err := live.SnapshotCandidate(registry, filepath.Join(t.TempDir(), "keys.json"), 1, 0, encryption.SnapshotCheckpoint{})
			require.NoError(t, err)
			_, _, err = seal()
			require.NoError(t, err)
			update, err := live.PrepareSnapshotRaftWrap(candidate, registry)
			require.NoError(t, err)
			publish, err := guard.PreparePublication(candidate)
			require.NoError(t, err)
			require.NoError(t, guard.ExchangeSnapshot(func() error { return nil }))
			require.Equal(t, generation, cache.RegistrationGeneration())
			require.Equal(t, test.registered, cache.Registered())
			require.Nil(t, update, "secondary registry has no process-wide writer authority")
			require.NoError(t, publish(func() {}))
			require.Equal(t, generation, cache.RegistrationGeneration())
			require.Equal(t, test.registered, cache.Registered())
		})
	}
}

// TestRetryUntilRegistered covers the §2.3 empty-catalog + active-
// envelope bootstrap edge that setupDistributionCatalog relies on: the
// helper must retry while fn returns ErrWriterNotRegistered, then return
// fn's result once it converges; return any non-gate error immediately;
// and surface a context.Canceled-chained error on clean shutdown
// (claude review on PR #847).
func TestRetryUntilRegistered(t *testing.T) {
	t.Parallel()

	t.Run("converges after transient ErrWriterNotRegistered", func(t *testing.T) {
		t.Parallel()
		calls := 0
		err := RetryUntilRegistered(context.Background(), "test", func() error {
			calls++
			if calls < 3 {
				return errors.WithStack(store.ErrWriterNotRegistered)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("retryUntilRegistered: %v", err)
		}
		if calls != 3 {
			t.Errorf("fn called %d times, want 3 (2 gate failures + 1 success)", calls)
		}
	})

	t.Run("returns non-gate error immediately", func(t *testing.T) {
		t.Parallel()
		sentinel := errors.New("some other failure")
		calls := 0
		err := RetryUntilRegistered(context.Background(), "test", func() error {
			calls++
			return sentinel
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("got %v, want the sentinel error", err)
		}
		if calls != 1 {
			t.Errorf("fn called %d times, want 1 (no retry on non-gate error)", calls)
		}
	})

	t.Run("immediate success", func(t *testing.T) {
		t.Parallel()
		calls := 0
		err := RetryUntilRegistered(context.Background(), "test", func() error {
			calls++
			return nil
		})
		if err != nil || calls != 1 {
			t.Errorf("got err=%v calls=%d, want nil/1", err, calls)
		}
	})

	t.Run("cancellation surfaces context.Canceled", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // already cancelled → first gate failure then ctx.Done()
		err := RetryUntilRegistered(ctx, "test", func() error {
			return errors.WithStack(store.ErrWriterNotRegistered)
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want a context.Canceled-chained error", err)
		}
	})
}

func TestRegistrationEntry_RoundTrips(t *testing.T) {
	t.Parallel()
	entry := RegistrationEntry(7, 0xABCD, 3)
	if entry[0] != fsmwire.OpRegistration {
		t.Fatalf("opcode = 0x%02x, want OpRegistration 0x%02x", entry[0], fsmwire.OpRegistration)
	}
	p, err := fsmwire.DecodeRegistration(entry[1:])
	if err != nil {
		t.Fatalf("DecodeRegistration: %v", err)
	}
	if p.DEKID != 7 || p.FullNodeID != 0xABCD || p.LocalEpoch != 3 {
		t.Errorf("decoded payload = %+v, want {7, 0xABCD, 3}", p)
	}
}

func TestRegistrationRequest_Fields(t *testing.T) {
	t.Parallel()
	req := RegistrationRequest(7, 0xABCD, 3)
	if req.GetDekId() != 7 {
		t.Errorf("DekId = %d, want 7", req.GetDekId())
	}
	if len(req.GetWriters()) != 1 {
		t.Fatalf("Writers = %d, want 1", len(req.GetWriters()))
	}
	w := req.GetWriters()[0]
	if w.GetFullNodeId() != 0xABCD || w.GetLocalEpoch() != 3 {
		t.Errorf("writer = {%d, %d}, want {0xABCD, 3}", w.GetFullNodeId(), w.GetLocalEpoch())
	}
}

func newRegistrationTestStore(t *testing.T) store.MVCCStore {
	t.Helper()
	st, err := store.NewPebbleStore(t.TempDir() + "/fsm.db")
	if err != nil {
		t.Fatalf("NewPebbleStore: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// testRegDEKID is the storage DEK id used across the registration
// tests (the wiringFor fixtures activate the same id).
const testRegDEKID uint32 = 7

func writeRegistryRow(t *testing.T, st store.MVCCStore, fullNodeID uint64, lastSeen uint16) {
	t.Helper()
	reg, err := store.WriterRegistryFor(st)
	if err != nil {
		t.Fatalf("WriterRegistryFor: %v", err)
	}
	val := encryption.EncodeRegistryValue(encryption.RegistryValue{
		FullNodeID: fullNodeID, FirstSeenLocalEpoch: lastSeen, LastSeenLocalEpoch: lastSeen,
	})
	if err := reg.SetRegistryRow(encryption.RegistryKey(testRegDEKID, encryption.NodeID16(fullNodeID)), val); err != nil {
		t.Fatalf("SetRegistryRow: %v", err)
	}
}

func TestRegistryLastSeen(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	const dekID uint32 = 7
	fullNodeID := etcdraftengine.DeriveNodeID("n1")

	reg, err := store.WriterRegistryFor(st)
	if err != nil {
		t.Fatalf("WriterRegistryFor: %v", err)
	}

	// No row → 0.
	got, err := registryLastSeen(reg, dekID, fullNodeID)
	if err != nil {
		t.Fatalf("registryLastSeen (no row): %v", err)
	}
	if got != 0 {
		t.Errorf("no-row last_seen = %d, want 0", got)
	}

	// After writing last_seen=5 → 5.
	writeRegistryRow(t, st, fullNodeID, 5)
	got, err = registryLastSeen(reg, dekID, fullNodeID)
	if err != nil {
		t.Fatalf("registryLastSeen (with row): %v", err)
	}
	if got != 5 {
		t.Errorf("with-row last_seen = %d, want 5", got)
	}
}

// TestRegistrationCommittedAtEpoch locks down the codex P1 round-1
// Only an exact (full_node_id, epoch) match opens the gate. Missing and
// older rows are unregistered; future epochs and collisions are errors.
func TestRegistrationCommittedAtEpoch(t *testing.T) {
	t.Parallel()
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	for _, tc := range []struct {
		name       string
		writeLast  *uint16 // nil → no row
		queryEpoch uint16
		want       bool
		wantErr    error
	}{
		{name: "missing_row", writeLast: nil, queryEpoch: 3, want: false},
		{name: "exact_match", writeLast: u16ptr(3), queryEpoch: 3, want: true},
		{name: "lastSeen_above_epoch", writeLast: u16ptr(5), queryEpoch: 3, wantErr: encryption.ErrLocalEpochRollback},
		{name: "lastSeen_below_epoch", writeLast: u16ptr(2), queryEpoch: 3, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := newRegistrationTestStore(t)
			if tc.writeLast != nil {
				writeRegistryRow(t, st, fullNodeID, *tc.writeLast)
			}
			assertRegistrationCommitted(t, st, fullNodeID, tc.queryEpoch, tc.want, tc.wantErr)
		})
	}
	t.Run("full_node_id_mismatch", func(t *testing.T) {
		t.Parallel()
		assertFullNodeIDMismatchReturnsFalse(t)
	})
}

func u16ptr(v uint16) *uint16 { return &v }

func assertRegistrationCommitted(t *testing.T, st store.MVCCStore, fullNodeID uint64, epoch uint16, want bool, wantErr error) {
	t.Helper()
	reg, err := store.WriterRegistryFor(st)
	if err != nil {
		t.Fatalf("WriterRegistryFor: %v", err)
	}
	got, err := registrationCommittedAtEpoch(reg, testRegDEKID, fullNodeID, epoch)
	if !errors.Is(err, wantErr) {
		t.Fatalf("registrationCommittedAtEpoch error = %v, want %v", err, wantErr)
	}
	if got != want {
		t.Errorf("registrationCommittedAtEpoch(epoch=%d) = %v, want %v", epoch, got, want)
	}
}

// assertFullNodeIDMismatchReturnsFalse writes a registry row under
// FullNodeID A, then queries with a different FullNodeID B that
// truncates to the same uint16 (§6.1 collision). The strict helper
// must reject the collision instead of opening the storage gate.
func assertFullNodeIDMismatchReturnsFalse(t *testing.T) {
	t.Helper()
	st := newRegistrationTestStore(t)
	reg, err := store.WriterRegistryFor(st)
	if err != nil {
		t.Fatalf("WriterRegistryFor: %v", err)
	}
	stored := uint64(0xAAAA_BBBB_CCCC_1234)
	val := encryption.EncodeRegistryValue(encryption.RegistryValue{
		FullNodeID: stored, FirstSeenLocalEpoch: 3, LastSeenLocalEpoch: 3,
	})
	key := encryption.RegistryKey(testRegDEKID, encryption.NodeID16(stored))
	if err := reg.SetRegistryRow(key, val); err != nil {
		t.Fatalf("SetRegistryRow: %v", err)
	}
	// Same low 16 bits, different upper bits → §6.1 collision query.
	colliding := (uint64(0x1111_2222_3333) << 16) | uint64(encryption.NodeID16(stored))
	if colliding == stored {
		t.Fatalf("colliding FullNodeID accidentally equals stored: %#x", stored)
	}
	ok, err := registrationCommittedAtEpoch(reg, testRegDEKID, colliding, 3)
	if !errors.Is(err, encryption.ErrWriterUint16Collision) {
		t.Fatalf("registrationCommittedAtEpoch error = %v, want collision", err)
	}
	if ok {
		t.Error("full_node_id_mismatch: want false (§6.1 uint16-collision must not short-circuit), got true")
	}
}

// wiringFor builds an encryptionWriteWiring with a non-nil cipher and a
// StateCache reflecting the given (activeDEK, envelopeActive) state.
func wiringFor(t *testing.T, activeDEK uint32, envelopeActive bool, epoch uint16) WriteWiring {
	t.Helper()
	cipher, err := encryption.NewCipher(encryption.NewKeystore())
	if err != nil {
		t.Fatalf("NewCipher: %v", err)
	}
	cache := encryption.NewStateCache()
	sc := &encryption.Sidecar{Version: encryption.SidecarVersion, StorageEnvelopeActive: envelopeActive}
	sc.Active.Storage = activeDEK
	cache.RefreshFromSidecar(sc)
	return WriteWiring{Cache: cache, Cipher: cipher, Epoch: epoch}
}

func TestBuildProcessStartRegistrationGate_NilGateBranches(t *testing.T) {
	t.Parallel()
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	for _, tc := range []struct {
		name string
		w    WriteWiring
		seed func(t *testing.T, st store.MVCCStore)
		// expectRegistered is the Stage 7a-2 direct-path gate state after
		// the ungated branch returns. Only the already-registered restart
		// seeds Registered() true (codex P1 on PR #843); the other ungated
		// branches leave it false (and the gate condition is false there
		// anyway, so encryptForKey never consults it).
		expectRegistered bool
	}{
		{name: "encryption_off", w: WriteWiring{Cache: encryption.NewStateCache()}}, // cipher nil
		// Design §2.3 fail-closed posture: a node that boots in Phase 0
		// (envelope inactive) skips registration without seeding
		// Registered(), so the per-DEK gate is NOT registered for the
		// active DEK. The Phase-0 boot itself emits no encrypted writes;
		// a runtime EnableStorageEnvelope would then fail closed until
		// the node (re)registers. This is the safe posture (no fail-OPEN
		// per §2.3).
		{name: "phase0_envelope_inactive", w: wiringFor(t, 7, false, 1)},
		{name: "not_bootstrapped", w: wiringFor(t, 0, true, 1)},
		{
			name:             "already_registered",
			w:                wiringFor(t, 7, true, 3),
			seed:             func(t *testing.T, st store.MVCCStore) { writeRegistryRow(t, st, fullNodeID, 3) },
			expectRegistered: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st := newRegistrationTestStore(t)
			if tc.seed != nil {
				tc.seed(t, st)
			}
			eg, _ := errgroup.WithContext(context.Background())
			gate, err := buildProcessStartRegistrationGate(
				context.Background(), eg, &kv.ShardedCoordinator{},
				&kv.ShardGroup{Store: st}, tc.w, "n1")
			if err != nil {
				t.Fatalf("buildProcessStartRegistrationGate: %v", err)
			}
			// Ungated == a non-nil gate with a nil Barrier (the
			// awaitRegistration short-circuit), so no encrypted write
			// ever blocks.
			if gate == nil || gate.Barrier != nil {
				t.Errorf("%s: expected ungated gate (nil Barrier), got %+v", tc.name, gate)
			}
			if got := tc.w.Cache.Registered(); got != tc.expectRegistered {
				t.Errorf("%s: Registered() = %v, want %v", tc.name, got, tc.expectRegistered)
			}
		})
	}
}

// TestRuntimeRegistrationTick_AlreadyRegisteredIsNoOp pins that the
// Stage 7b watcher tick body does nothing when the cache reports
// Registered() == true (e.g., the process-start propose path already
// marked it).
func TestRuntimeRegistrationTick_AlreadyRegisteredIsNoOp(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	w := wiringFor(t, testRegDEKID, true, 5)
	w.Cache.MarkRegistered(testRegDEKID) // pre-marked
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, testRegDEKID, etcdraftengine.DeriveNodeID("n1"))
	if !w.Cache.Registered() {
		t.Error("pre-marked Registered() flipped to false")
	}
}

// TestRuntimeRegistrationTick_EnvelopeInactiveIsNoOp pins the Phase-0
// short-circuit (envelope still inactive → gate not consulted → no
// propose needed).
func TestRuntimeRegistrationTick_EnvelopeInactiveIsNoOp(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	w := wiringFor(t, testRegDEKID, false /*envelope inactive*/, 5)
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, testRegDEKID, etcdraftengine.DeriveNodeID("n1"))
	if w.Cache.Registered() {
		t.Error("envelope inactive but Registered() flipped true")
	}
}

// TestRuntimeRegistrationTick_NotBootstrappedIsNoOp pins the
// pre-bootstrap-with-no-active-DEK short-circuit (ActiveStorageKeyID
// returns !ok).
func TestRuntimeRegistrationTick_NotBootstrappedIsNoOp(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	// Envelope on but no active DEK (impossible in production but
	// captures the not-bootstrapped guard explicitly).
	w := wiringFor(t, 0 /*no active DEK*/, true, 0)
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, 0, etcdraftengine.DeriveNodeID("n1"))
	if w.Cache.Registered() {
		t.Error("no active DEK but Registered() flipped true")
	}
}

// TestRuntimeRegistrationTick_CutoverInScopeProposes pins the Branch A
// (Phase-0 boot → runtime cutover) path: bootDEK==activeDEK,
// envelope just flipped active, registry pre-populated so
// verifyRegistered short-circuits — the tick marks Registered() true.
func TestRuntimeRegistrationTick_CutoverInScopeProposes(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	const epoch uint16 = 5
	// Pre-populate the registry so verifyRegistered returns true and
	// runWriterRegistration short-circuits to MarkRegistered without
	// needing a real coordinator/engine.
	writeRegistryRow(t, st, fullNodeID, epoch)

	w := wiringFor(t, testRegDEKID, true /*envelope active*/, epoch)
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, testRegDEKID /*bootDEK==activeDEK*/, fullNodeID)
	if !w.Cache.Registered() {
		t.Error("cutover branch did not MarkRegistered (Registered=false)")
	}
}

// TestRuntimeRegistrationTick_PreBootstrapInScopeProposes pins the
// Branch B (pre-bootstrap boot → runtime bootstrap+cutover) path:
// bootDEK==0, activeDEK=X (newly bootstrapped), w.epoch==0; the tick
// proposes for (X, node, 0). This is the codex P1 round-2 fix:
// bootDEKID==0 keeps the skip-condition false so the watcher does NOT
// treat the new DEK as a rotation.
func TestRuntimeRegistrationTick_PreBootstrapInScopeProposes(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	// w.epoch==0 (pre-bootstrap load), active DEK X just installed.
	writeRegistryRow(t, st, fullNodeID, 0) // pre-populated → verify short-circuits

	w := wiringFor(t, testRegDEKID /*activeDEK=X*/, true, 0 /*w.epoch=0*/)
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, 0 /*bootDEK=0*/, fullNodeID)
	if !w.Cache.Registered() {
		t.Error("pre-bootstrap branch did not MarkRegistered (Registered=false)")
	}
}

// TestRuntimeRegistrationTick_PreBootstrapRotateBeforeCutoverProposes
// pins design §5 item 6b (PR #853): the bootstrap→rotate→cutover
// sub-path. A node that booted in Phase 0 (bootDEKID==0) and then
// observes a runtime Bootstrap followed by a rotation to a different
// DEK *before* its cutover (activeDEK = Y ≠ original-bootstrapped DEK,
// w.epoch == 0) MUST still propose for Y — the scope check's rotation
// branch (`bootDEKID != 0 && activeDEK != bootDEKID`) is short-circuited
// by `bootDEKID == 0`. Without this test the guard is one operand swap
// away from a regression that would silently leave the watcher fail-
// closed indefinitely.
//
// After 7b' replaces the deferred-skip branch with an in-scope propose,
// the `bootDEKID==0` short-circuit remains the cutover/pre-bootstrap
// route that 7b' did not touch.
func TestRuntimeRegistrationTick_PreBootstrapRotateBeforeCutoverProposes(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	// activeDEK Y=99 (≠ original bootstrap DEK), w.epoch=0, bootDEK=0.
	const rotatedDEK uint32 = 99
	// Pre-populate the registry under DEK 99 so verifyRegistered
	// short-circuits without needing a real coordinator/engine.
	preSeedRegistryRow(t, st, rotatedDEK, fullNodeID, 0)

	w := wiringFor(t, rotatedDEK, true, 0 /*w.epoch=0*/)
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, 0 /*bootDEK=0*/, fullNodeID)
	if !w.Cache.Registered() {
		t.Error("bootstrap→rotate→cutover sub-path did not MarkRegistered (Registered=false); bootDEKID==0 should keep the rotation branch off")
	}
}

// TestRuntimeRegistrationTick_RotationInScopeVerifyShortCircuits pins
// Stage 7b' §3.2's in-scope rotation propose path. A node that booted
// with bootDEKID=X then observes a runtime RotateDEK to Y MUST propose
// (Y, node, w.epoch) — applyRotateDEK wrote Keys[Y].LocalEpoch=w.epoch
// per 7b' §3.1 so the §9.1 startup guard sees a monotone advance on
// next restart. The test pre-populates a registry row at (Y, node,
// w.epoch) so verifyRegistered short-circuits and the success-side
// MarkRegistered fires.
func TestRuntimeRegistrationTick_RotationInScopeVerifyShortCircuits(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	const bootDEK, rotatedDEK uint32 = 7, 8
	const wepoch uint16 = 5

	// Pre-populate (Y, node, 5) so verifyRegistered's exact-match
	// check returns true and runWriterRegistration short-circuits to
	// MarkRegistered without needing a real coordinator/engine.
	preSeedRegistryRow(t, st, rotatedDEK, fullNodeID, wepoch)

	w := wiringFor(t, rotatedDEK, true, wepoch)
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, bootDEK, fullNodeID)
	if !w.Cache.Registered() {
		t.Error("7b' rotation in-scope path did not MarkRegistered (Registered=false); applyRotateDEK + verifyRegistered short-circuit + MarkRegistered should flip the cache")
	}
}

// TestRuntimeRegistrationTick_RotationAlreadyRegisteredIsNoOp pins
// 7b' §3.2's check ordering step (1): once cache.Registered() is true
// for the active DEK (a prior tick MarkRegistered'd it), a subsequent
// tick is a no-op — runtimeRegistrationInScope's first guard returns
// before re-proposing.
func TestRuntimeRegistrationTick_RotationAlreadyRegisteredIsNoOp(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	const bootDEK, rotatedDEK uint32 = 7, 8
	const wepoch uint16 = 5
	preSeedRegistryRow(t, st, rotatedDEK, fullNodeID, wepoch)

	w := wiringFor(t, rotatedDEK, true, wepoch)
	// First tick: registers.
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, bootDEK, fullNodeID)
	if !w.Cache.Registered() {
		t.Fatalf("first tick failed prerequisite: Registered=false")
	}
	// Second tick: no-op via cache.Registered() short-circuit (step 1).
	// To assert "no propose happened", we pass a nil coordinator —
	// runtimeRegistrationInScope must return (_, false) before
	// runWriterRegistration is reached. If the short-circuit fails,
	// the tick would attempt to read from a nil coordinator and panic.
	runtimeRegistrationTick(context.Background(), nil, /*nil coordinator pins the short-circuit*/
		&kv.ShardGroup{Store: st}, w, bootDEK, fullNodeID)
	if !w.Cache.Registered() {
		t.Error("second tick unexpectedly cleared Registered()")
	}
}

// TestRuntimeRegistrationTick_RotationToYetAnotherDEKReProposes pins
// 7b' §3.2 fresh-rotation propose: after registering for Y, a
// subsequent rotation to Z triggers a fresh propose because
// cache.Registered() returns false (single-DEK StateCache: active=Z
// while registered=Y, mismatch). On success cache.Registered() flips
// true for Z.
func TestRuntimeRegistrationTick_RotationToYetAnotherDEKReProposes(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	const bootDEK, rotateY, rotateZ uint32 = 7, 8, 9
	const wepoch uint16 = 5
	preSeedRegistryRow(t, st, rotateY, fullNodeID, wepoch)
	preSeedRegistryRow(t, st, rotateZ, fullNodeID, wepoch)

	w := wiringFor(t, rotateY, true, wepoch)
	// Register Y.
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, bootDEK, fullNodeID)
	if !w.Cache.Registered() {
		t.Fatalf("first tick (Y) failed: Registered=false")
	}
	// Rotation Y→Z: refresh sidecar to flip activeStorageDEKID.
	sc := &encryption.Sidecar{Version: encryption.SidecarVersion, StorageEnvelopeActive: true}
	sc.Active.Storage = rotateZ
	w.Cache.RefreshFromSidecar(sc)
	if w.Cache.Registered() {
		t.Fatalf("after rotation Y→Z: cache.Registered() unexpectedly true; the single-DEK cache should report mismatch")
	}
	// Second tick on Z: re-proposes, MarkRegistered(Z) flips cache.
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, bootDEK, fullNodeID)
	if !w.Cache.Registered() {
		t.Error("rotation-to-Z tick did not MarkRegistered")
	}
}

// TestRuntimeRegistrationTick_RotationOscillationBtoCtoBReProposes
// pins 7b' §3.2.2 documented steady-state: B → C → B oscillation.
// After registering B then C, the single-DEK StateCache holds C; a
// rotation back to B leaves cache.Registered() == false (active=B,
// registered=C mismatch). The watcher re-proposes (safe via §4.1
// case-2 idempotent on the existing B row); MarkRegistered(B) flips
// the cache back.
func TestRuntimeRegistrationTick_RotationOscillationBtoCtoBReProposes(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	const bootDEK, dekB, dekC uint32 = 7, 8, 9
	const wepoch uint16 = 5
	preSeedRegistryRow(t, st, dekB, fullNodeID, wepoch)
	preSeedRegistryRow(t, st, dekC, fullNodeID, wepoch)

	w := wiringFor(t, dekB, true, wepoch)
	// Register B.
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, bootDEK, fullNodeID)
	if !w.Cache.Registered() {
		t.Fatalf("register B failed: Registered=false")
	}
	// Rotate B → C; tick registers C.
	scC := &encryption.Sidecar{Version: encryption.SidecarVersion, StorageEnvelopeActive: true}
	scC.Active.Storage = dekC
	w.Cache.RefreshFromSidecar(scC)
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, bootDEK, fullNodeID)
	if !w.Cache.Registered() {
		t.Fatalf("register C failed: Registered=false")
	}
	// Rotate C → B: §3.2.2 — cache holds C; Registered() == false
	// when active flips to B → watcher re-proposes; success path
	// MarkRegisters B.
	scB := &encryption.Sidecar{Version: encryption.SidecarVersion, StorageEnvelopeActive: true}
	scB.Active.Storage = dekB
	w.Cache.RefreshFromSidecar(scB)
	if w.Cache.Registered() {
		t.Fatalf("after rotation C→B: cache.Registered() unexpectedly true; single-DEK cache should mismatch")
	}
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, bootDEK, fullNodeID)
	if !w.Cache.Registered() {
		t.Error("rotation C→B re-propose did not MarkRegistered (Registered=false)")
	}
}

// TestRuntimeRegistrationTick_StaleMarkRegisteredRecoveryReProposes
// pins the gemini CRITICAL fix on PR #864: even if a stale
// MarkRegistered(oldDEK) from the 7a process-start goroutine lands
// AFTER 7b' has already MarkRegistered(newDEK) — making
// cache.Registered() return false for activeDEK=newDEK — the next
// watcher tick MUST re-propose for newDEK. The earlier draft's
// lastRegisteredDEK gate caused a permanent fail-closed in this race
// by short-circuiting the rotation branch on activeDEK ==
// lastRegisteredDEK. The fix is to let cache.Registered() be the
// sole gate; §4.1 case-2 idempotent acceptance makes the recovery
// re-propose a no-op apply.
func TestRuntimeRegistrationTick_StaleMarkRegisteredRecoveryReProposes(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	const bootDEK, newDEK, oldDEK uint32 = 7, 8, 5
	const wepoch uint16 = 5
	preSeedRegistryRow(t, st, newDEK, fullNodeID, wepoch)

	w := wiringFor(t, newDEK, true, wepoch)
	// 7b' tick registers for the new DEK.
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, bootDEK, fullNodeID)
	if !w.Cache.Registered() {
		t.Fatalf("initial registration failed: Registered=false")
	}
	// Simulate a stale MarkRegistered(oldDEK) from a long-running
	// 7a process-start goroutine that was racing with the cluster's
	// rotation. This overwrites registeredStorageDEKID; the cache
	// now reports Registered() == false (active=newDEK != oldDEK).
	w.Cache.MarkRegistered(oldDEK)
	if w.Cache.Registered() {
		t.Fatalf("after stale MarkRegistered(%d): cache.Registered() should be false (active=%d != registered=%d)", oldDEK, newDEK, oldDEK)
	}
	// Next watcher tick MUST recover by re-proposing for newDEK.
	// With the earlier lastRegisteredDEK gate this would have been a
	// permanent fail-closed (lastRegisteredDEK == newDEK ==
	// activeDEK → scope returns (_, false)). With the fix, cache.
	// Registered() == false → step (1) falls through → rotation
	// branch propose → MarkRegistered(newDEK) → Registered() true.
	runtimeRegistrationTick(context.Background(), &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, w, bootDEK, fullNodeID)
	if !w.Cache.Registered() {
		t.Error("recovery tick did not re-MarkRegistered after stale MarkRegistered race; gemini CRITICAL on PR #864 fail-closed regression")
	}
}

// preSeedRegistryRow seeds a writer-registry row at
// (dekID, node, epoch) so verifyRegistered short-circuits and
// runWriterRegistration's MarkRegistered side effect fires without a
// real coordinator/engine. The hardcoded writeRegistryRow helper uses
// testRegDEKID; this variant takes the DEK id so 7b' rotation tests
// can target the rotated DEK.
func preSeedRegistryRow(t *testing.T, st store.MVCCStore, dekID uint32, fullNodeID uint64, epoch uint16) {
	t.Helper()
	reg, err := store.WriterRegistryFor(st)
	if err != nil {
		t.Fatalf("WriterRegistryFor: %v", err)
	}
	val := encryption.EncodeRegistryValue(encryption.RegistryValue{
		FullNodeID: fullNodeID, FirstSeenLocalEpoch: epoch, LastSeenLocalEpoch: epoch,
	})
	if err := reg.SetRegistryRow(encryption.RegistryKey(dekID, encryption.NodeID16(fullNodeID)), val); err != nil {
		t.Fatalf("SetRegistryRow(dek=%d, epoch=%d): %v", dekID, epoch, err)
	}
}

func TestRuntimeRaftRegistrationTick_WaitsForInstalledWrap(t *testing.T) {
	t.Parallel()
	path := t.TempDir() + "/keys.json"
	const raftDEKID uint32 = 4
	const raftEpoch uint16 = 7
	if err := encryption.WriteSidecar(path, &encryption.Sidecar{
		Version:                  encryption.SidecarVersion,
		RaftEnvelopeCutoverIndex: 99,
		Active:                   encryption.ActiveKeys{Raft: raftDEKID},
		Keys: map[string]encryption.SidecarKey{
			"4": {Purpose: encryption.SidecarPurposeRaft, Wrapped: []byte("raft-wrapped-key")},
		},
	}); err != nil {
		t.Fatalf("WriteSidecar: %v", err)
	}

	var cutover atomic.Uint64
	gate := &RaftRegistrationGate{}
	w := WriteWiring{
		RaftEpoch:        raftEpoch,
		RaftRegistration: gate,
		RaftEnvelope: &RaftEnvelopeRuntime{
			Groups:       map[uint64]*kv.ShardGroup{},
			CutoverIndex: &cutover,
		},
	}
	runtimeRaftRegistrationTick(context.Background(), nil, nil, w, etcdraftengine.DeriveNodeID("n1"), path)
	if gate.Registered(raftDEKID, raftEpoch) {
		t.Fatal("raft registration was marked before the in-process wrap was installed")
	}
}

func TestRuntimeRaftRegistrationTick_MarksCommittedRegistrationAfterWrapInstall(t *testing.T) {
	t.Parallel()
	path := t.TempDir() + "/keys.json"
	const raftDEKID uint32 = 4
	const raftEpoch uint16 = 7
	if err := encryption.WriteSidecar(path, &encryption.Sidecar{
		Version:                  encryption.SidecarVersion,
		RaftEnvelopeCutoverIndex: 99,
		Active:                   encryption.ActiveKeys{Raft: raftDEKID},
		Keys: map[string]encryption.SidecarKey{
			"4": {Purpose: encryption.SidecarPurposeRaft, Wrapped: []byte("raft-wrapped-key")},
		},
	}); err != nil {
		t.Fatalf("WriteSidecar: %v", err)
	}
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	st := newRegistrationTestStore(t)
	preSeedRegistryRow(t, st, raftDEKID, fullNodeID, raftEpoch)

	cipher, nonceFactory := newTestRaftEnvelopeRuntimeDeps(t)
	var cutover atomic.Uint64
	gate := &RaftRegistrationGate{}
	runtime, err := NewRaftEnvelopeRuntime(cipher, nonceFactory, 99, raftDEKID, &cutover, raftEpoch, fullNodeID, gate)
	if err != nil {
		t.Fatalf("newRaftEnvelopeRuntime: %v", err)
	}
	w := WriteWiring{
		RaftEpoch:        raftEpoch,
		RaftRegistration: gate,
		RaftEnvelope:     runtime,
	}
	runtimeRaftRegistrationTick(context.Background(), &kv.ShardedCoordinator{}, &kv.ShardGroup{Store: st}, w, fullNodeID, path)
	if !gate.Registered(raftDEKID, raftEpoch) {
		t.Fatal("committed raft registration was not marked after the wrap was installed")
	}
}

func TestRuntimeRaftRegistrationTick_LeaderUsesBarrieredPropose(t *testing.T) {
	t.Parallel()
	const raftDEKID uint32 = 4
	const raftEpoch uint16 = 7
	path := writeRaftCutoverSidecarForStartup(t, raftDEKID, 0, 99)
	st := newRegistrationTestStore(t)
	fullNodeID := etcdraftengine.DeriveNodeID("n1")

	cipher, nonceFactory := newTestRaftEnvelopeRuntimeDeps(t)
	var cutover atomic.Uint64
	gate := &RaftRegistrationGate{}
	runtime, err := NewRaftEnvelopeRuntime(cipher, nonceFactory, 99, raftDEKID, &cutover, raftEpoch, fullNodeID, gate)
	if err != nil {
		t.Fatalf("newRaftEnvelopeRuntime: %v", err)
	}
	w := WriteWiring{
		RaftEpoch:        raftEpoch,
		RaftRegistration: gate,
		RaftEnvelope:     runtime,
	}
	proposer := &recordingMembershipProposer{}
	group := &kv.ShardGroup{Store: st, Engine: proposer}
	coord := kv.NewShardedCoordinator(distribution.NewEngine(), map[uint64]*kv.ShardGroup{1: group}, 1, kv.NewHLC(), nil)

	runtimeRaftRegistrationTick(context.Background(), coord, group, w, fullNodeID, path)

	if proposer.proposeCalls != 1 {
		t.Fatalf("Propose calls = %d, want 1", proposer.proposeCalls)
	}
	if proposer.proposeAdminCalls != 0 {
		t.Fatalf("ProposeAdmin calls = %d, want 0", proposer.proposeAdminCalls)
	}
	if !gate.Registered(raftDEKID, raftEpoch) {
		t.Fatal("successful raft registration propose did not mark the raft registration gate")
	}
}

func TestRuntimeRaftRegistrationTick_SnapshotDiscardsPausedWatcher(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed bool
	}{
		{"committed row", true},
		{"proposal completed", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const dekID, epoch, cutoverIndex = 4, 7, 99
			nodeID := etcdraftengine.DeriveNodeID("n1")
			path := writeRaftCutoverSidecarForStartup(t, dekID, 0, cutoverIndex)
			st := newRegistrationTestStore(t)
			if tc.committed {
				preSeedRegistryRow(t, st, dekID, nodeID, epoch)
			}
			cipher, nonceFactory := newTestRaftEnvelopeRuntimeDeps(t)
			cache := encryption.NewStateCache()
			gate := &RaftRegistrationGate{snapshotWriteCache: cache}
			runtime, err := NewRaftEnvelopeRuntime(cipher, nonceFactory, cutoverIndex, dekID, &atomic.Uint64{}, epoch, nodeID, gate)
			require.NoError(t, err)
			proposer := &recordingMembershipProposer{}
			group := &kv.ShardGroup{Store: st, Engine: proposer}
			runtime.AttachGroup(1, group)
			coord := kv.NewShardedCoordinator(distribution.NewEngine(), map[uint64]*kv.ShardGroup{1: group}, 1, kv.NewHLC(), nil)
			w := WriteWiring{Cache: cache, RaftRegistration: gate, RaftEpoch: epoch, RaftEnvelope: runtime}
			tick := func() { runtimeRaftRegistrationTick(t.Context(), coord, group, w, nodeID, path) }
			// A tick started after preparation still observes the old registry
			// until the selected snapshot is published.
			registry, err := store.WriterRegistryFor(st)
			require.NoError(t, err)
			keys := encryption.NewKeystore()
			require.NoError(t, keys.Set(dekID, make([]byte, encryption.KeySize)))
			live, err := encryption.NewApplier(registry, ApplierOptionsFor(wiringFakeKEK{}, keys, path, w)...)
			require.NoError(t, err)
			guard := live.LockSnapshotGeneration()
			defer guard.Release()
			selected, err := store.WriterRegistryFor(newRegistrationTestStore(t))
			require.NoError(t, err)
			candidate, seal, err := live.SnapshotCandidate(selected, filepath.Join(t.TempDir(), "candidate.json"), cutoverIndex, cutoverIndex, encryption.SnapshotCheckpoint{})
			require.NoError(t, err)
			_, _, err = seal()
			require.NoError(t, err)
			update, err := live.PrepareSnapshotRaftWrap(candidate, selected)
			require.NoError(t, err)
			publish, err := guard.PreparePublication(candidate)
			require.NoError(t, err)

			// Stop the first registration mutation after the tick has its
			// evidence. Let snapshot publication pass through the same fence.
			paused, resume, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var first atomic.Bool
			fence := func() func() {
				if first.CompareAndSwap(false, true) {
					close(paused)
					<-resume
				}
				return func() {}
			}
			gate.beforeEncryptionChange.Store(&fence)
			go func() {
				defer close(done)
				tick()
			}()
			release := sync.OnceFunc(func() { close(resume) })
			defer func() {
				release()
				<-done
			}()
			select {
			case <-paused:
			case <-done:
				t.Fatal("watcher exited before marking registration")
			case <-time.After(5 * time.Second):
				t.Fatal("watcher did not reach registration fence")
			}

			// The selected generation has the same DEK and epoch, but no
			// matching row. Its wrapper must still reject ordinary proposals
			// after the old tick finishes.
			preSeedRegistryRow(t, st, dekID, nodeID, epoch-1)
			require.NoError(t, guard.ExchangeSnapshot(func() error { return nil }))
			// Complete the old registry read/proposal while the receipt is pending.
			release()
			<-done
			require.False(t, gate.Registered(dekID, epoch))
			_, err = group.RaftPayloadWrap()([]byte("proposal"))
			require.ErrorIs(t, err, store.ErrWriterNotRegistered)
			if tc.committed {
				require.Zero(t, proposer.proposeCalls)
			} else {
				require.Equal(t, 1, proposer.proposeCalls)
			}

			require.NoError(t, publish(update))
			require.True(t, cache.SnapshotWritesFenced())
			guard.CompletePublication()
			require.False(t, gate.Registered(dekID, epoch))
			preSeedRegistryRow(t, st, dekID, nodeID, epoch)
			tick()
			_, err = group.RaftPayloadWrap()([]byte("proposal"))
			require.NoError(t, err)
		})
	}
}

func TestValidateRaftRegistrationStartupEpochRejectsEqualRegistryRow(t *testing.T) {
	t.Parallel()
	const raftDEKID uint32 = 4
	const raftEpoch uint16 = 7
	path := writeRaftCutoverSidecarForStartup(t, raftDEKID, 0, 99)
	st := newRegistrationTestStore(t)
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	preSeedRegistryRow(t, st, raftDEKID, fullNodeID, raftEpoch)

	w := WriteWiring{
		RaftEpoch:    raftEpoch,
		RaftEnvelope: &RaftEnvelopeRuntime{},
	}
	err := ValidateRaftRegistrationStartupEpoch(&kv.ShardGroup{Store: st}, w, "n1", path)
	if !errors.Is(err, encryption.ErrLocalEpochRollback) {
		t.Fatalf("validateRaftRegistrationStartupEpoch: want ErrLocalEpochRollback, got %v", err)
	}
}

func TestValidateRaftRegistrationStartupEpochAllowsStrictlyAhead(t *testing.T) {
	t.Parallel()
	const raftDEKID uint32 = 4
	const raftEpoch uint16 = 7
	path := writeRaftCutoverSidecarForStartup(t, raftDEKID, 0, 99)
	st := newRegistrationTestStore(t)
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	preSeedRegistryRow(t, st, raftDEKID, fullNodeID, raftEpoch-1)

	w := WriteWiring{
		RaftEpoch:    raftEpoch,
		RaftEnvelope: &RaftEnvelopeRuntime{},
	}
	if err := ValidateRaftRegistrationStartupEpoch(&kv.ShardGroup{Store: st}, w, "n1", path); err != nil {
		t.Fatalf("validateRaftRegistrationStartupEpoch: %v", err)
	}
}

// TestBuildProcessStartRegistrationGate_BehindEpochFailsClosed pins
// codex P1: a strictly-behind epoch (registry last_seen > bumped epoch)
// must fail closed (error) rather than skip ungated. The §9.1 rollback
// guard should catch this earlier, but if a stale sidecar slips past,
// the intent step must refuse rather than serve with a behind epoch.
func TestBuildProcessStartRegistrationGate_BehindEpochFailsClosed(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	// Registry ahead of the bumped epoch (last_seen=5 > epoch=3).
	writeRegistryRow(t, st, fullNodeID, 5)

	eg, _ := errgroup.WithContext(context.Background())
	gate, err := buildProcessStartRegistrationGate(
		context.Background(), eg, &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, wiringFor(t, 7, true, 3), "n1")
	if err == nil {
		t.Fatal("expected fail-closed error on behind epoch, got nil")
	}
	if gate != nil {
		t.Errorf("behind-epoch should return nil gate, got %+v", gate)
	}
}

func TestBuildProcessStartRegistrationGate_ProposeBranchArmsBarrier(t *testing.T) {
	t.Parallel()
	st := newRegistrationTestStore(t)
	fullNodeID := etcdraftengine.DeriveNodeID("n1")
	// Registry behind the bumped epoch (last_seen=2 < epoch=3) → propose.
	writeRegistryRow(t, st, fullNodeID, 2)

	ctx, cancel := context.WithCancel(context.Background())
	eg, egCtx := errgroup.WithContext(ctx)
	// The propose goroutine uses egCtx; cancel stops it (a zero
	// coordinator reports not-leader + no leader address, so it just
	// retries until ctx ends).
	gate, err := buildProcessStartRegistrationGate(
		egCtx, eg, &kv.ShardedCoordinator{},
		&kv.ShardGroup{Store: st}, wiringFor(t, 7, true, 3), "n1")
	if err != nil {
		t.Fatalf("buildProcessStartRegistrationGate: %v", err)
	}
	if gate == nil {
		t.Fatal("propose branch should return a non-nil gate")
	}
	if gate.Barrier == nil {
		t.Error("propose branch gate must carry an open barrier")
	}
	if gate.StorageEnvelopeActive == nil || gate.ActiveStorageKeyID == nil {
		t.Error("gate predicates must be wired")
	}
	// Barrier must still be open (registration cannot commit against the
	// zero coordinator): a non-blocking read should not succeed.
	select {
	case <-gate.Barrier:
		t.Error("barrier closed unexpectedly without a committed registration")
	default:
	}
	cancel()
	_ = eg.Wait()
}

func TestProposeWriterRegistration_LeaderUsesBarrieredPropose(t *testing.T) {
	t.Parallel()
	engine := distribution.NewEngine()
	proposer := &recordingMembershipProposer{}
	groups := map[uint64]*kv.ShardGroup{1: {Engine: proposer}}
	coord := kv.NewShardedCoordinator(engine, groups, 1, kv.NewHLC(), nil)
	req := RegistrationRequest(testRegDEKID, 0x1234, 3)

	err := ProposeWriterRegistration(
		context.Background(),
		coord,
		proposer,
		&kv.GRPCConnCache{},
		RegistrationEntry(testRegDEKID, 0x1234, 3),
		req,
	)
	if err != nil {
		t.Fatalf("proposeWriterRegistration: %v", err)
	}
	if proposer.proposeCalls != 1 {
		t.Fatalf("Propose calls = %d, want 1", proposer.proposeCalls)
	}
	if proposer.proposeAdminCalls != 0 {
		t.Fatalf("ProposeAdmin calls = %d, want 0", proposer.proposeAdminCalls)
	}
}
