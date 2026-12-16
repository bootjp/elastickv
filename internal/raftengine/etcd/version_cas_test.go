package etcd

import (
	"crypto/sha256"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/encryptiontest"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestRouteScopedPreflightHintIsNotAuthority(t *testing.T) {
	e := &Engine{}
	ctx := raftengine.WithVersionCASProof(t.Context(), raftengine.VersionCASProof{Term: 1, ConfigurationIndex: 1})
	req := proposalRequest{ctx: ctx, payload: []byte(raftengine.RouteScopedMigrationFrame)}
	index, err := e.preflightRouteProposal(req)
	require.NoError(t, err)
	require.Zero(t, index)
	require.ErrorIs(t, e.checkVersionCASProposal(req, index), raftengine.ErrVersionCASUnavailable)
	req.ctx = raftengine.WithRoutePreflight(ctx)
	_, err = e.preflightRouteProposal(req)
	require.ErrorIs(t, err, raftengine.ErrVersionCASUnavailable)
}

func TestVersionCASConfigurationCheckedAtAppend(t *testing.T) {
	engine, err := Open(t.Context(), OpenConfig{
		NodeID: 1, LocalID: "n1", LocalAddress: "127.0.0.1:7001",
		DataDir: t.TempDir(), Bootstrap: true, StateMachine: &testStateMachine{},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	st := engine.Status()
	require.NotZero(t, st.ConfigurationIndex)
	payloads := [][]byte{[]byte(raftengine.MigrationVersionIdentityFrame), []byte(raftengine.VersionCASFrame + "test")}
	for i, payload := range payloads {
		_, err := engine.Propose(t.Context(), payload)
		require.ErrorIs(t, err, raftengine.ErrVersionCASUnavailable)
		for _, proof := range []raftengine.VersionCASProof{
			{Term: st.Term + 1, ConfigurationIndex: st.ConfigurationIndex},
			{Term: st.Term, ConfigurationIndex: st.ConfigurationIndex + 1},
		} {
			_, err := engine.Propose(raftengine.WithVersionCASProof(t.Context(), proof), payload)
			require.ErrorIs(t, err, raftengine.ErrVersionCASUnavailable)
		}

		proof := raftengine.VersionCASProof{Term: st.Term, ConfigurationIndex: st.ConfigurationIndex}
		result, err := engine.Propose(raftengine.WithVersionCASProof(t.Context(), proof), payload)
		require.NoError(t, err)
		require.Equal(t, st.LastLogIndex+uint64(i)+1, result.CommitIndex, "only a matching proof may append")
	}
}

func TestEncryptedVersionCASRequiresProofBeforeAppend(t *testing.T) {
	for _, test := range []struct {
		name    string
		cutover uint64
	}{
		{name: "pending", cutover: inertRaftCutoverIndex()},
		{name: "active", cutover: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			cipher, keyID := raftCipherFixture(t)
			fsm := &testStateMachine{}
			engine, err := Open(t.Context(), OpenConfig{
				NodeID: 1, LocalID: "n1", LocalAddress: "127.0.0.1:7001",
				DataDir: t.TempDir(), Bootstrap: true, StateMachine: fsm,
				RaftCipher: cipher, RaftCutoverIndex: func() uint64 { return test.cutover },
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, engine.Close()) })
			for _, frame := range [][]byte{
				[]byte(raftengine.VersionCASFrame + "test"),
				[]byte(raftengine.MigrationVersionIdentityFrame),
			} {
				payload, err := encryption.WrapRaftPayload(cipher, keyID, newRaftNonce(t), frame)
				require.NoError(t, err)
				before := engine.Status()
				_, err = engine.Propose(t.Context(), payload)
				require.ErrorIs(t, err, raftengine.ErrVersionCASUnavailable)
				require.Equal(t, before.LastLogIndex, engine.Status().LastLogIndex)
				stale := raftengine.VersionCASProof{Term: before.Term + 1, ConfigurationIndex: before.ConfigurationIndex}
				_, err = engine.Propose(raftengine.WithVersionCASProof(t.Context(), stale), payload)
				require.ErrorIs(t, err, raftengine.ErrVersionCASUnavailable)
				require.Equal(t, before.LastLogIndex, engine.Status().LastLogIndex)
				proof := raftengine.VersionCASProof{Term: before.Term, ConfigurationIndex: before.ConfigurationIndex}
				_, err = engine.Propose(raftengine.WithVersionCASProof(t.Context(), proof), payload)
				require.NoError(t, err)
				if test.cutover == 1 {
					applied := fsm.Applied()
					require.Equal(t, frame, applied[len(applied)-1])
				}
			}
		})
	}
}

func TestRouteScopedMigrationActivationRejectedBeforeAppend(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		t.Run(map[bool]string{false: "clear", true: "encrypted"}[encrypted], func(t *testing.T) {
			cipher, keyID := raftCipherFixture(t)
			engine, err := Open(t.Context(), OpenConfig{
				NodeID: 1, LocalID: "n1", LocalAddress: "127.0.0.1:7001",
				DataDir: t.TempDir(), Bootstrap: true, StateMachine: &testStateMachine{},
				RaftCipher: cipher, RaftCutoverIndex: inertRaftCutoverIndex,
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, engine.Close()) })
			before := engine.Status()
			activation, err := kv.MarshalRouteScopedMigrationActivation(kv.RouteScopedMigrationActivation{
				DrainFence: [32]byte{2},
				Group:      1, Lineage: [16]byte{1}, Attempt: [32]byte{1},
				Configuration:     raftengine.NativeConfiguration{Index: before.ConfigurationIndex, Voters: []uint64{1}},
				LogicalActivation: store.MVCCActivation{Group: 1, Lineage: [16]byte{1}, Index: 2, ConfigurationIndex: 1, Term: 1, EntryDigest: [32]byte{1}}, Manifest: kv.RouteScopedMigrationManifest(), Authorization: []byte("test"),
			})
			require.NoError(t, err)
			payload := activation
			if encrypted {
				payload, err = encryption.WrapRaftPayload(cipher, keyID, newRaftNonce(t), activation)
				require.NoError(t, err)
			}
			proof := raftengine.VersionCASProof{Term: before.Term, ConfigurationIndex: before.ConfigurationIndex}
			_, err = engine.Propose(raftengine.WithVersionCASProof(t.Context(), proof), payload)
			require.ErrorIs(t, err, raftengine.ErrVersionCASUnavailable)
			require.Equal(t, before.LastLogIndex, engine.Status().LastLogIndex)
			result, err := engine.Propose(t.Context(), []byte("ordinary"))
			require.NoError(t, err)
			require.Equal(t, before.LastLogIndex+1, result.CommitIndex)
		})
	}
}

func TestVersionCleanupRejectedAtNativeAppend(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		t.Run(map[bool]string{false: "clear", true: "encrypted"}[encrypted], func(t *testing.T) {
			cipher, keyID := raftCipherFixture(t)
			engine, err := Open(t.Context(), OpenConfig{
				NodeID: 1, LocalID: "n1", LocalAddress: "127.0.0.1:7001",
				DataDir: t.TempDir(), Bootstrap: true, StateMachine: &testStateMachine{},
				RaftCipher: cipher, RaftCutoverIndex: inertRaftCutoverIndex,
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, engine.Close()) })
			before := engine.Status()
			req := &pb.CleanupMigrationRequest{JobId: 7, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS}
			version, err := kv.MarshalMigrationCleanupCommand(req)
			require.NoError(t, err)
			exact, err := kv.MarshalMVCCCleanupPlan(store.MVCCCleanupPlan{Done: true})
			require.NoError(t, err)
			promotion, err := kv.MarshalMigrationPromoteCommand(&pb.PromoteStagedVersionsRequest{JobId: 7})
			require.NoError(t, err)
			planned, err := kv.MarshalMVCCPromotionPlan(store.MVCCPromotionPlan{})
			require.NoError(t, err)
			digest := sha256.Sum256([]byte("unissued"))
			logical, err := kv.MarshalRetireV4SourceBracket(&pb.MigrationV4RetireSourceBracketRequest{JobId: 7,
				SourceGroupId: 1, BracketId: 1, SourceLineage: digest[:], HeaderDigest: digest[:],
				ActivationDigest: digest[:], ManifestDigest: digest[:], ReceiptDigest: digest[:]})
			require.NoError(t, err)
			for _, tc := range []struct {
				frame []byte
				want  error
			}{
				{version, store.ErrMigrationCleanupCutover},
				{logical, store.ErrMigrationCleanupCutover},
				{[]byte{raftengine.RetireV4SourceBracketOpcode, 1}, store.ErrMigrationCleanupCutover},
				{[]byte{0x0d}, store.ErrMigrationCleanupCutover},
				{[]byte{0x0d, 0x10, 0x7f}, store.ErrMigrationCleanupCutover},
				{[]byte{0x0d, 0xff}, store.ErrMigrationCleanupCutover},
				{exact, store.ErrMigrationCleanupCutover},
				{promotion, store.ErrMigrationCleanupCutover},
				{planned, store.ErrMigrationCleanupCutover},
				{[]byte("\x06MVI\x04"), raftengine.ErrVersionCASUnavailable},
				{[]byte("\x06MVI\x05retired-transition"), raftengine.ErrVersionCASUnavailable},
				{[]byte("\x06MVI\x7f"), raftengine.ErrVersionCASUnavailable},
				{[]byte("\x06MVI\x03junk"), raftengine.ErrVersionCASUnavailable},
			} {
				frame := tc.frame
				payload := frame
				if encrypted {
					payload, err = encryption.WrapRaftPayload(cipher, keyID, newRaftNonce(t), frame)
					require.NoError(t, err)
				}
				proof := raftengine.VersionCASProof{Term: before.Term, ConfigurationIndex: before.ConfigurationIndex}
				for _, propose := range []func() error{
					func() error { _, err := engine.Propose(t.Context(), payload); return err },
					func() error { _, err := engine.ProposeIfTerm(t.Context(), before.Term, payload); return err },
					func() error { _, err := engine.ProposeAdmin(t.Context(), payload); return err },
					func() error {
						_, err := engine.Propose(raftengine.WithVersionCASProof(t.Context(), proof), payload)
						return err
					},
				} {
					require.ErrorIs(t, propose(), tc.want)
					require.Equal(t, before.LastLogIndex, engine.Status().LastLogIndex)
				}
			}
			metadata, err := kv.MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{
				JobId: 7, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_METADATA,
			})
			require.NoError(t, err)
			hold, err := kv.MarshalMVCCHistoryHold(kv.MVCCHistoryHoldCommand{})
			require.NoError(t, err)
			if encrypted {
				hold, err = encryption.WrapRaftPayload(cipher, keyID, newRaftNonce(t), hold)
				require.NoError(t, err)
				metadata, err = encryption.WrapRaftPayload(cipher, keyID, newRaftNonce(t), metadata)
				require.NoError(t, err)
			}
			result, err := engine.Propose(t.Context(), metadata)
			require.NoError(t, err)
			require.Equal(t, before.LastLogIndex+1, result.CommitIndex)
			result, err = engine.Propose(t.Context(), hold)
			require.NoError(t, err)
			require.Equal(t, before.LastLogIndex+2, result.CommitIndex)
		})
	}
}

func TestVersionCleanupUnknownRaftKeyRejectedBeforeAppend(t *testing.T) {
	for _, test := range []struct {
		name    string
		cutover uint64
	}{
		{name: "active", cutover: 1},
		{name: "pending", cutover: inertRaftCutoverIndex()},
	} {
		t.Run(test.name, func(t *testing.T) {
			cipher, keyID := raftCipherFixture(t)
			engine, err := Open(t.Context(), OpenConfig{
				NodeID: 1, LocalID: "n1", LocalAddress: "127.0.0.1:7001",
				DataDir: t.TempDir(), Bootstrap: true, StateMachine: &testStateMachine{},
				RaftCipher: cipher, RaftCutoverIndex: func() uint64 { return test.cutover },
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, engine.Close()) })
			before := engine.Status()
			frame, err := kv.MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{
				JobId: 7, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
			})
			require.NoError(t, err)
			future := encryptiontest.NewCipher(t, keyID+1)
			payload, err := encryption.WrapRaftPayload(future, keyID+1, newRaftNonce(t), frame)
			require.NoError(t, err)
			_, err = engine.Propose(t.Context(), payload)
			require.ErrorIs(t, err, encryption.ErrUnknownKeyID)
			require.Equal(t, before.LastLogIndex, engine.Status().LastLogIndex)
		})
	}
}
