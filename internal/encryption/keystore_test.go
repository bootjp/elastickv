package encryption_test

import (
	"bytes"
	"crypto/rand"
	"slices"
	"sync"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
)

func TestKeystore_SetDEK(t *testing.T) {
	t.Parallel()
	ks := encryption.NewKeystore()
	dek := make([]byte, encryption.KeySize)
	if _, err := rand.Read(dek); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	if err := ks.Set(42, dek); err != nil {
		t.Fatalf("Set: %v", err)
	}
	got, ok := ks.DEK(42)
	if !ok {
		t.Fatal("DEK(42) reported not found")
	}
	if !bytes.Equal(got[:], dek) {
		t.Fatal("DEK(42) returned different bytes")
	}
}

// TestKeystore_DEK_ValueCopy confirms DEK returns an array by value, so a
// caller mutating the result cannot leak back into the live keystore.
// This is the type-safe alternative to a defensive []byte copy: the
// signature itself enforces immutability of the live entry.
func TestKeystore_DEK_ValueCopy(t *testing.T) {
	t.Parallel()
	ks := encryption.NewKeystore()
	dek := make([]byte, encryption.KeySize)
	dek[0] = 0xAA
	if err := ks.Set(1, dek); err != nil {
		t.Fatalf("Set: %v", err)
	}
	got, ok := ks.DEK(1)
	if !ok {
		t.Fatal("DEK(1) not found")
	}
	// Mutate the value copy via copy() so we don't take &got[0] directly
	// — gosec G602 is over-cautious about [N]byte indexing in tests.
	corruptor := [1]byte{0xCC}
	copy(got[:], corruptor[:])
	got2, ok := ks.DEK(1)
	if !ok {
		t.Fatal("DEK(1) not found on second call")
	}
	wantPrefix := [1]byte{0xAA}
	if !bytes.Equal(got2[:1], wantPrefix[:]) {
		t.Fatalf("keystore was mutated via value copy: got2[:1]=%x, want %x", got2[:1], wantPrefix[:])
	}
}

func TestKeystore_AEAD_FoundAndMissing(t *testing.T) {
	t.Parallel()
	ks := encryption.NewKeystore()
	dek := make([]byte, encryption.KeySize)
	if _, err := rand.Read(dek); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	if err := ks.Set(99, dek); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if aead, ok := ks.AEAD(99); !ok || aead == nil {
		t.Fatal("AEAD(99) should return a non-nil AEAD")
	}
	if _, ok := ks.AEAD(123); ok {
		t.Fatal("AEAD(123) should report not found")
	}
}

func TestKeystore_Set_RejectsReservedKeyID(t *testing.T) {
	t.Parallel()
	ks := encryption.NewKeystore()
	dek := make([]byte, encryption.KeySize)
	err := ks.Set(encryption.ReservedKeyID, dek)
	if !errors.Is(err, encryption.ErrReservedKeyID) {
		t.Fatalf("expected ErrReservedKeyID, got %v", err)
	}
	if ks.Has(encryption.ReservedKeyID) {
		t.Fatal("ReservedKeyID was inserted despite the rejection")
	}
}

func TestKeystore_Set_RejectsBadKeySize(t *testing.T) {
	t.Parallel()
	ks := encryption.NewKeystore()
	for _, n := range []int{0, 1, 16, 24, 31, 33, 64} {
		err := ks.Set(7, make([]byte, n))
		if !errors.Is(err, encryption.ErrBadKeySize) {
			t.Fatalf("len=%d: expected ErrBadKeySize, got %v", n, err)
		}
	}
}

func TestKeystore_Set_CopiesInput(t *testing.T) {
	t.Parallel()
	ks := encryption.NewKeystore()
	dek := make([]byte, encryption.KeySize)
	dek[0] = 0xAA
	if err := ks.Set(1, dek); err != nil {
		t.Fatalf("Set: %v", err)
	}
	// Mutate caller's slice; the keystore copy must be unaffected.
	dek[0] = 0xBB
	got, ok := ks.DEK(1)
	if !ok {
		t.Fatal("DEK(1) reported not found")
	}
	wantPrefix := [1]byte{0xAA}
	if !bytes.Equal(got[:1], wantPrefix[:]) {
		t.Fatalf("keystore aliased input: got[:1]=%x, want %x", got[:1], wantPrefix[:])
	}
}

func TestKeystore_Delete(t *testing.T) {
	t.Parallel()
	ks := encryption.NewKeystore()
	dek := make([]byte, encryption.KeySize)
	_ = ks.Set(1, dek)
	_ = ks.Set(2, dek)
	ks.Delete(1)
	if ks.Has(1) {
		t.Fatal("Delete(1) left it present")
	}
	if !ks.Has(2) {
		t.Fatal("Delete(1) removed unrelated keys")
	}
	// Delete on an absent key must be a no-op (no panic, no error).
	ks.Delete(999)
}

func TestKeystore_IDs_Sorted(t *testing.T) {
	t.Parallel()
	ks := encryption.NewKeystore()
	dek := make([]byte, encryption.KeySize)
	for _, id := range []uint32{5, 1, 9, 3, 7} {
		if err := ks.Set(id, dek); err != nil {
			t.Fatalf("Set(%d): %v", id, err)
		}
	}
	got := ks.IDs()
	want := []uint32{1, 3, 5, 7, 9}
	if len(got) != len(want) {
		t.Fatalf("IDs() length: got %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("IDs()[%d] = %d, want %d", i, got[i], want[i])
		}
	}
}

func TestKeystore_Len(t *testing.T) {
	t.Parallel()
	ks := encryption.NewKeystore()
	if ks.Len() != 0 {
		t.Fatalf("empty Len() = %d, want 0", ks.Len())
	}
	dek := make([]byte, encryption.KeySize)
	_ = ks.Set(1, dek)
	_ = ks.Set(2, dek)
	if ks.Len() != 2 {
		t.Fatalf("Len() after 2 Sets = %d, want 2", ks.Len())
	}
	ks.Delete(1)
	if ks.Len() != 1 {
		t.Fatalf("Len() after Delete = %d, want 1", ks.Len())
	}
}

// Keep a stable entry visible to readers while each writer advances its own
// window. Each insert publishes a new ID and the map stays small.
func TestKeystore_Concurrent(t *testing.T) {
	t.Parallel()
	const (
		stableID   uint32 = 1
		writers    uint32 = 4
		readers           = 16
		iterations uint32 = 5_000
		retained   uint32 = 16
	)

	ks := encryption.NewKeystore()
	stable := [encryption.KeySize]byte{0xAA}
	if err := setAndCheckKeystoreEntry(ks, stableID, stable); err != nil {
		t.Fatal(err)
	}

	// Bracket one insert per writer with two reads per reader. Signal each
	// phase even on failure so that every worker can return.
	var initialReads, firstWrites, intermediateReads sync.WaitGroup
	initialReads.Add(readers)
	firstWrites.Add(int(writers))
	intermediateReads.Add(readers)
	var workers errgroup.Group
	firstIDs := []uint32{stableID}
	want := []uint32{stableID}
	for w := range writers {
		first := stableID + 1 + w*iterations
		firstIDs = append(firstIDs, first)
		for id := first + iterations - retained; id < first+iterations; id++ {
			want = append(want, id)
		}
		workers.Go(func() error {
			dek := [encryption.KeySize]byte{0xBB}
			initialReads.Wait()
			err := setAndCheckKeystoreEntry(ks, first, dek)
			firstWrites.Done()
			if err != nil {
				return err
			}
			intermediateReads.Wait()
			return advanceKeystoreWindow(ks, dek, first, iterations, retained)
		})
	}
	for range readers {
		workers.Go(func() error {
			err := checkKeystoreSnapshots(ks, stableID, stable, firstIDs[:1], 1)
			initialReads.Done()
			firstWrites.Wait()
			if err == nil {
				err = checkKeystoreSnapshots(ks, stableID, stable, firstIDs, 1)
			}
			intermediateReads.Done()
			if err != nil {
				return err
			}
			return checkKeystoreSnapshots(ks, stableID, stable, nil, iterations-2)
		})
	}
	if err := workers.Wait(); err != nil {
		t.Fatal(err)
	}
	if got := ks.IDs(); !slices.Equal(got, want) {
		t.Fatalf("retained keystore IDs = %v, want %v", got, want)
	}
}

// The first entry is already visible to every reader.
func advanceKeystoreWindow(ks *encryption.Keystore, dek [encryption.KeySize]byte, first, iterations, retained uint32) error {
	for i := uint32(1); i < iterations; i++ {
		id := first + i
		if err := setAndCheckKeystoreEntry(ks, id, dek); err != nil {
			return err
		}
		if i >= retained {
			ks.Delete(id - retained)
		}
	}
	return nil
}

func setAndCheckKeystoreEntry(ks *encryption.Keystore, id uint32, dek [encryption.KeySize]byte) error {
	if err := ks.Set(id, dek[:]); err != nil {
		return errors.Wrapf(err, "insert ID %d", id)
	}
	if got, ok := ks.DEK(id); !ok || got != dek {
		return errors.Newf("entry %d missing or changed immediately after Set", id)
	}
	return nil
}

func checkKeystoreSnapshots(ks *encryption.Keystore, stableID uint32, stable [encryption.KeySize]byte, want []uint32, iterations uint32) error {
	for range iterations {
		if err := checkKeystoreIDs(ks.IDs(), stableID, want); err != nil {
			return err
		}
		// Only the stable entry must survive across these independent reads.
		if got, ok := ks.DEK(stableID); !ok || got != stable {
			return errors.New("stable entry is missing or changed")
		}
		if aead, ok := ks.AEAD(stableID); !ok || aead == nil {
			return errors.New("stable entry lost its AEAD")
		}
	}
	return nil
}

func checkKeystoreIDs(ids []uint32, stableID uint32, want []uint32) error {
	if want != nil && !slices.Equal(ids, want) {
		return errors.Newf("snapshot IDs = %v, want %v", ids, want)
	}
	if len(ids) == 0 || ids[0] != stableID {
		return errors.New("snapshot lost the stable ID")
	}
	for i := 1; i < len(ids); i++ {
		if ids[i] <= ids[i-1] {
			return errors.New("snapshot IDs are not strictly increasing")
		}
	}
	return nil
}

// TestKeystore_ZeroValueRead covers the nil-safe contract for the
// read-side methods (PR #719 CodeRabbit Major: contradiction with the
// Cipher zero-value pattern). A zero-value Keystore and a nil receiver
// must both behave as the empty keystore rather than nil-deref panic.
func TestKeystore_ZeroValueRead(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		k    *encryption.Keystore
	}{
		{"zero-value", &encryption.Keystore{}},
		{"nil receiver", (*encryption.Keystore)(nil)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got, ok := tc.k.AEAD(1); got != nil || ok {
				t.Fatalf("AEAD: got=%v ok=%v, want nil/false", got, ok)
			}
			if got, ok := tc.k.DEK(1); got != ([encryption.KeySize]byte{}) || ok {
				t.Fatalf("DEK: ok=%v, want zero/false", ok)
			}
			if tc.k.Has(1) {
				t.Fatal("Has: got true, want false")
			}
			if got := tc.k.IDs(); got != nil {
				t.Fatalf("IDs: got %v, want nil", got)
			}
			if got := tc.k.Len(); got != 0 {
				t.Fatalf("Len: got %d, want 0", got)
			}
			tc.k.Delete(1) // must not panic
		})
	}
}

// TestKeystore_NilReceiverSet exercises the only mutating operation
// where the nil-safety contract is "fail with typed error" rather
// than "no-op": Set on a nil receiver cannot install a key, so it
// reports ErrNilKeystore.
func TestKeystore_NilReceiverSet(t *testing.T) {
	t.Parallel()
	var k *encryption.Keystore
	dek := make([]byte, encryption.KeySize)
	err := k.Set(1, dek)
	if !errors.Is(err, encryption.ErrNilKeystore) {
		t.Fatalf("expected ErrNilKeystore, got %v", err)
	}
}

// TestKeystore_SetConflict locks down the PR #719 CodeRabbit Major
// finding on Set: re-Set under an existing keyID with the same DEK
// bytes is idempotent (returns nil), but a Set with DIFFERENT bytes
// returns ErrKeyConflict instead of silently replacing live key
// material — replacement would render every envelope already
// persisted under that id undecryptable.
func TestKeystore_SetConflict(t *testing.T) {
	t.Parallel()
	t.Run("idempotent same DEK", func(t *testing.T) {
		ks := encryption.NewKeystore()
		dek := make([]byte, encryption.KeySize)
		dek[0] = 0xAA
		if err := ks.Set(7, dek); err != nil {
			t.Fatalf("first Set: %v", err)
		}
		if err := ks.Set(7, dek); err != nil {
			t.Fatalf("second Set with identical bytes returned %v, want nil (idempotent)", err)
		}
		if ks.Len() != 1 {
			t.Fatalf("Len after duplicate Set = %d, want 1", ks.Len())
		}
	})
	t.Run("conflicting DEK rejected", func(t *testing.T) {
		ks := encryption.NewKeystore()
		dek1 := make([]byte, encryption.KeySize)
		dek1[0] = 0xAA
		if err := ks.Set(7, dek1); err != nil {
			t.Fatalf("first Set: %v", err)
		}
		dek2 := make([]byte, encryption.KeySize)
		dek2[0] = 0xBB // differs in first byte
		err := ks.Set(7, dek2)
		if !errors.Is(err, encryption.ErrKeyConflict) {
			t.Fatalf("expected ErrKeyConflict, got %v", err)
		}
		// Original DEK must remain intact.
		got, ok := ks.DEK(7)
		if !ok {
			t.Fatal("DEK(7) reported not found after conflict rejection")
		}
		if !bytes.Equal(got[:1], []byte{0xAA}) {
			t.Fatalf("conflicting Set silently replaced bytes: got[:1]=%x want %x",
				got[:1], []byte{0xAA})
		}
	})
}
