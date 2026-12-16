package server

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/kek"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const mvccRecoveryProvisionDirEnv = "ELASTICKV_MVCC_RECOVERY_PROVISION_DIR"

// DispatchMVCCMigration handles the offline preparation mode before the server
// opens any listeners.
func DispatchMVCCMigration(args []string, output, diagnostics io.Writer) (bool, error) {
	if len(args) == 0 {
		return false, nil
	}
	switch args[0] {
	case "provision-mvcc-learner":
		return true, dispatchMVCCLearnerProvision(args[1:], diagnostics)
	case "provision-mvcc-recovery":
		return true, dispatchMVCCRecoveryProvision(args[1:], diagnostics)
	case "sign-mvcc-activation":
		return true, dispatchSignMVCCActivation(args[1:], output, diagnostics)
	case "prepare-mvcc-v2":
		return true, dispatchPrepareMVCCMigration(args, output, diagnostics)
	default:
		return false, nil
	}
}

func dispatchPrepareMVCCMigration(args []string, output, diagnostics io.Writer) error {
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	dir := flags.String("raft-data-dir", "", "Local Raft group directory containing fsm.db, snap and wal")
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return errors.WithStack(err)
	}
	if *dir == "" || flags.NArg() != 0 {
		return errors.New("prepare-mvcc-v2 requires --raft-data-dir")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	result, err := prepareOfflineMVCCMigration(ctx, filepath.Clean(*dir))
	if err != nil {
		return err
	}
	return errors.WithStack(json.NewEncoder(output).Encode(result))
}

func dispatchMVCCRecoveryProvision(args []string, diagnostics io.Writer) error {
	flags := flag.NewFlagSet("provision-mvcc-recovery", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	dir := flags.String("raft-data-dir", "", "Local Raft group directory")
	provisionDir := flags.String("provision-dir", "", "Private destination directory outside the Raft data volume")
	id := flags.String("raft-id", "", "Replica's configured Raft ID")
	protected := flags.String("protected-peer-config-dir", "", "Independent peer configuration for an accepted protected baseline")
	sidecar := flags.String("encryption-sidecar", "", "Existing keys.json for an encrypted Raft group")
	kekFile := flags.String("kek-file", "", "KEK file for offline decryption")
	kekURI := flags.String("kek-uri", "", "Configured KEK provider URI for offline decryption")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return errors.WithStack(err)
	}
	if *dir == "" || *provisionDir == "" || *id == "" || flags.NArg() != 0 {
		return errors.New("provision-mvcc-recovery requires --raft-data-dir, --provision-dir and --raft-id")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	return provisionOfflineMVCCRecovery(ctx, filepath.Clean(*dir), *provisionDir, *id, offlineMVCCKeys{*sidecar, *kekFile, *kekURI}, *protected)
}

type offlineMVCCKeys struct{ sidecar, kekFile, kekURI string }

func (o offlineMVCCKeys) load(ctx context.Context) (result etcd.MVCCRecoveryEncryption, err error) {
	if o.sidecar == "" {
		if o.kekFile != "" || o.kekURI != "" {
			return result, errors.New("offline encryption requires the existing sidecar")
		}
		return result, nil
	}
	state, err := encryption.ReadSidecar(o.sidecar)
	if err != nil {
		return result, errors.WithStack(err)
	}
	wrapper, err := kek.NewWrapperFromSources(ctx, o.kekFile, o.kekURI)
	if err != nil || wrapper == nil {
		return result, errors.Join(errors.New("offline encryption requires a configured KEK"), err)
	}
	keys := encryption.NewKeystore()
	if err := encryption.HydrateKeystoreFromSidecar(keys, wrapper, state); err != nil {
		return result, errors.WithStack(err)
	}
	result.Cipher, err = encryption.NewCipher(keys)
	result.RaftCutoverIndex = state.RaftEnvelopeCutoverIndex
	return result, errors.WithStack(err)
}

func provisionOfflineMVCCRecovery(ctx context.Context, dir, provisionDir, id string, keys offlineMVCCKeys, protectedConfig string) (err error) {
	owner, err := etcd.AcquireRaftDirectoryOwnership(dir)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	// Protected provisioning validates the protected marker, intent and
	// baseline under the same ownership in provisionProtectedMVCCRecovery.
	if protectedConfig == "" {
		if err := verifyUnprotectedMVCCEngineMarker(dir); err != nil {
			return err
		}
	}
	crypto, err := keys.load(ctx)
	if err != nil {
		return err
	}
	a, err := store.ProbeOfflineMVCCActivation(filepath.Join(dir, "fsm.db"), crypto.Cipher)
	if err != nil {
		return errors.WithStack(err)
	}
	entry := raftengine.AppliedEntryIdentity{Index: a.Index, Term: a.Term, Digest: a.EntryDigest}
	if protectedConfig != "" {
		return provisionProtectedMVCCRecovery(ctx, dir, provisionDir, id, a, entry, crypto, owner, protectedConfig)
	}
	return errors.WithStack(etcd.ProvisionMVCCRecovery(ctx, dir, provisionDir, owner, a.Group, raftengine.DeriveNodeID(id), a.Lineage, entry, crypto))
}

func verifyUnprotectedMVCCEngineMarker(dir string) error {
	marker, exists, err := noderuntime.ReadRaftEngineMarkerFence(filepath.Join(dir, noderuntime.RaftEngineMarkerFile))
	if err != nil {
		return errors.WithStack(err)
	}
	if !exists || marker.Engine != noderuntime.RaftEngineEtcd {
		return errors.New("MVCC recovery provisioning requires an existing etcd group")
	}
	return nil
}

func provisionProtectedMVCCRecovery(ctx context.Context, dir, provision, id string, activation store.MVCCActivation,
	entry raftengine.AppliedEntryIdentity, crypto etcd.MVCCRecoveryEncryption, owner *etcd.RaftDirectoryOwnership, configDir string,
) error {
	config, err := clusterbootstrap.LoadBootstrapPeerConfig(filepath.Join(configDir, fmt.Sprintf("group-%d.json", activation.Group)))
	if err != nil {
		return errors.WithStack(err)
	}
	if config.Local.Cluster != activation.Lineage {
		return errors.New("protected MVCC activation does not match the native Raft lineage")
	}
	group := noderuntime.GroupSpec{ID: activation.Group, Address: config.Local.Address}
	spec, err := clusterbootstrap.LoadGroupBootstrapSpec(id, group, dir, configDir)
	if err != nil {
		return errors.WithStack(err)
	}
	protected, err := loadProtectedMVCCStartup(ctx, spec, owner)
	if err != nil {
		return err
	}
	return errors.WithStack(etcd.ProvisionProtectedMVCCRecovery(ctx, dir, provision, owner, protected.archive, entry, crypto))
}

func prepareOfflineMVCCMigration(ctx context.Context, dir string) (result store.MemComparableMigrationResult, err error) {
	started := time.Now()
	phase := "acquire_ownership"
	defer func() {
		attrs := []any{"group_dir", dir, "source_format", "v1", "destination_format", "v2", "phase", phase,
			"elapsed", time.Since(started), "rows", result.Rows, "source_bytes", result.SourceBytes,
			"candidate_bytes", result.CandidateBytes, "applied_index", result.Cut.AppliedIndex}
		if err != nil {
			slog.Error("MVCC migration preparation failed", append(attrs, "error", err)...)
		} else {
			slog.Info("MVCC migration candidate prepared", attrs...)
		}
	}()
	ownership, err := etcd.AcquireOfflineBaselineOwnership(dir)
	if err != nil {
		return result, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, ownership.Close()) }()
	phase = "verify_group"
	marker, exists, err := noderuntime.ReadRaftEngineMarkerFence(filepath.Join(dir, noderuntime.RaftEngineMarkerFile))
	if err != nil {
		return result, errors.WithStack(err)
	}
	if !exists || marker.Engine != noderuntime.RaftEngineEtcd {
		return result, errors.New("preparing a v2 candidate requires an existing etcd group")
	}
	index, digest, err := etcd.ReadOfflineMVCCMigrationCut(ctx, dir, ownership)
	if err != nil {
		return result, errors.WithStack(err)
	}
	phase = "prepare_candidate"
	result, err = store.PrepareMemComparableMigration(ctx, dir, store.MemComparableMigrationCut{AppliedIndex: index, RaftDigest: digest})
	if err == nil {
		phase = "complete"
	}
	return result, errors.WithStack(err)
}
