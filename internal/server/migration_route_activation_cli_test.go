package server

import (
	"bytes"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/json"
	"io"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestDispatchSignRouteV4Activation(t *testing.T) {
	const raftID = "voter"
	member := raftengine.DeriveNodeID(raftID)
	pub, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	keyPath := filepath.Join(t.TempDir(), "voter.pem")
	multiEnablementPEM(t, keyPath, "PRIVATE KEY", der)

	dir := t.TempDir()
	trust := mvccActivationTrust{Group: 2, Lineage: [16]byte{1}, Members: map[uint64][]byte{member: pub}}
	writeMVCCActivationTestJSON(t, dir, "group-2.trust.json", trust)
	inventory := store.MigrationDrainInventory{
		Group: trust.Group, Lineage: trust.Lineage, Index: 13, CatalogIndex: 1,
		FenceDigest: [32]byte{1}, Jobs: []store.MigrationDrainJob{},
	}
	attempt, err := inventory.ActivationAttempt()
	require.NoError(t, err)
	conf := raftengine.NativeConfiguration{Index: 7, Voters: []uint64{member},
		Members: []raftengine.NativeConfigurationMember{{ID: member, Address: "localhost:9000"}}}
	logical := store.MVCCActivation{Group: trust.Group, Lineage: trust.Lineage, Index: 6,
		ConfigurationIndex: 4, Term: 1, EntryDigest: [32]byte{1}}
	request := kv.RouteDrainRequest{Inventory: inventory, Activation: kv.RouteScopedMigrationActivation{
		Group: trust.Group, Lineage: trust.Lineage, Configuration: conf, Attempt: attempt,
		DrainFence: inventory.FenceDigest, LogicalActivation: logical, Manifest: kv.RouteScopedMigrationManifest(),
	}}
	args := []string{"sign-mvcc-activation", "--route-v4", "--legacy-history-drained",
		"--activation-dir", dir, "--group", "2", "--raft-id", raftID, "--signing-key", keyPath}

	t.Run("emits signed request", func(t *testing.T) {
		writeMVCCActivationTestJSON(t, dir, "group-2.route-v4.json", request)
		var output bytes.Buffer
		handled, err := DispatchMVCCMigration(args, &output, io.Discard)
		require.True(t, handled)
		require.NoError(t, err)
		var signed kv.RouteDrainRequest
		require.NoError(t, json.Unmarshal(output.Bytes(), &signed))
		require.NoError(t, trust.verifyRouteScopedApprovals(signed.Activation, conf, attempt, logical))
		signed.Activation.Authorization = nil
		require.Equal(t, request, signed)
	})

	t.Run("rejects inventory changed after attempt", func(t *testing.T) {
		changed := request
		changed.Inventory.CatalogIndex++
		writeMVCCActivationTestJSON(t, dir, "group-2.route-v4.json", changed)
		var output bytes.Buffer
		handled, err := DispatchMVCCMigration(args, &output, io.Discard)
		require.True(t, handled)
		require.ErrorIs(t, err, kv.ErrMVCCActivationUnauthorized)
		require.Zero(t, output.Len())
	})
}
