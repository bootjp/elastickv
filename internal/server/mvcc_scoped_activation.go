package server

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"slices"
	"time"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const scopedMigrationRequestArtifact = "route-request"

func signScopedMigrationActivation(dir string, group, member uint64, keyPath string, output io.Writer) error {
	trust, err := loadMVCCActivationTrust(dir, group)
	if err != nil || trust == nil {
		return errors.Join(kv.ErrMVCCActivationUnauthorized, err)
	}
	var p kv.MigrationDrainPublication
	if err := readMVCCActivationArtifact(dir, group, scopedMigrationRequestArtifact, &p); err != nil {
		return err
	}
	key, err := readMVCCActivationSigningKey(keyPath)
	if err != nil {
		return err
	}
	if err := trust.addScopedMigrationApproval(&p, member, key); err != nil {
		return err
	}
	return errors.WithStack(json.NewEncoder(output).Encode(p))
}

func (t mvccActivationTrust) addScopedMigrationApproval(p *kv.MigrationDrainPublication, member uint64, key ed25519.PrivateKey) error {
	if err := p.Inventory.VerifyTerminal(); err != nil {
		return errors.WithStack(err)
	}
	cmd := p.Activation
	public, ok := key.Public().(ed25519.PublicKey)
	configuration := cmd.Configuration
	if !ok || t.Group != cmd.Group || t.Lineage != cmd.Lineage || !public.Equal(ed25519.PublicKey(t.Members[member])) ||
		(!slices.Contains(configuration.Voters, member) && !slices.Contains(configuration.Learners, member)) {
		return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	cmd.Authorization = nil
	frame, err := kv.MarshalRouteScopedMigrationActivation(cmd)
	if err != nil {
		return errors.WithStack(err)
	}
	statement := routeScopedActivationStatement(frame, member)
	p.Activation.Authorization, err = addMVCCMemberApproval(p.Activation.Authorization, statement, member, key)
	if err != nil {
		return err
	}
	_, err = kv.MarshalMigrationDrainPublication(*p)
	return errors.WithStack(err)
}

func watchScopedMigrationActivation(ctx context.Context, rt *clusterbootstrap.GroupRuntime, proposer raftengine.Proposer, dir string) error {
	trust, err := loadMVCCActivationTrust(dir, rt.Spec.ID)
	if err != nil || trust == nil {
		return err
	}
	tick := time.NewTicker(mvccActivationPollInterval)
	defer tick.Stop()
	var lastError string
	for {
		attempt, cancel := context.WithTimeout(ctx, mvccActivationProposalTimeout)
		done, err := submitScopedMigrationActivation(attempt, rt, proposer, dir, trust)
		cancel()
		if done {
			return nil
		}
		if err != nil && err.Error() != lastError && ctx.Err() == nil {
			lastError = err.Error()
			slog.Warn("scoped migration activation request rejected", "group_id", rt.Spec.ID, "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

type scopedMigrationActivationStore interface {
	store.MVCCStore
	store.RaftControlMetadataStore
	store.MVCCActivationStore
	store.MigrationDrainInventoryStore
	LastAppliedIndex() (uint64, bool, error)
}

type scopedMigrationNativeConfiguration interface {
	NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool)
}

func submitScopedMigrationActivation(ctx context.Context, rt *clusterbootstrap.GroupRuntime, proposer raftengine.Proposer, dir string, trust *mvccActivationTrust) (bool, error) {
	var p kv.MigrationDrainPublication
	if err := readMVCCActivationArtifact(dir, trust.Group, scopedMigrationRequestArtifact, &p); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	st, ok := rt.Store.(scopedMigrationActivationStore)
	if !ok {
		return false, errors.WithStack(store.ErrNotSupported)
	}
	if _, err := store.ReadRouteActivationRecord(ctx, st); !errors.Is(err, store.ErrKeyNotFound) {
		return err == nil, errors.WithStack(err)
	}
	engine := rt.SnapshotEngine()
	if engine == nil || engine.State() != raftengine.StateLeader {
		return false, nil
	}
	return false, proposeScopedMigrationActivation(ctx, rt, proposer, st, engine, trust, p)
}

func proposeScopedMigrationActivation(ctx context.Context, rt *clusterbootstrap.GroupRuntime, proposer raftengine.Proposer, st scopedMigrationActivationStore, engine raftengine.Engine, trust *mvccActivationTrust, p kv.MigrationDrainPublication) error {
	frame, err := kv.MarshalMigrationDrainPublication(p)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := verifyScopedMigrationRequest(ctx, engine, st, trust, p.Activation); err != nil {
		return err
	}
	cut, err := scopedMigrationProposalCut(st, engine)
	if err != nil {
		return err
	}
	if cut == p.Inventory.Index-1 {
		if err := checkMigrationDrainReplacement(ctx, st, p.Inventory.CatalogIndex); err != nil {
			return err
		}
		if err := applyScopedMigrationProposal(ctx, rt, proposer, frame); err != nil {
			return err
		}
	}
	if err := verifyPublishedMigrationDrain(ctx, st, engine, p); err != nil {
		return err
	}
	frame, err = kv.MarshalRouteScopedMigrationActivation(p.Activation)
	if err != nil {
		return errors.WithStack(err)
	}
	return applyScopedMigrationProposal(ctx, rt, proposer, frame)
}

func verifyScopedMigrationRequest(ctx context.Context, engine raftengine.Engine, st scopedMigrationActivationStore, trust *mvccActivationTrust, cmd kv.RouteScopedMigrationActivation) error {
	reader, ok := engine.(scopedMigrationNativeConfiguration)
	if !ok {
		return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	conf, term, ready := reader.NativeConfigurationSnapshot()
	if !ready || term != engine.Status().Term {
		return errors.WithStack(kv.ErrMigrationActivationCutChanged)
	}
	if err := verifyScopedMigrationFences(ctx, st); err != nil {
		return err
	}
	logical, found, err := st.ReadMVCCActivation(ctx)
	if err != nil || !found {
		return errors.Join(kv.ErrMVCCActivationUnauthorized, err)
	}
	return trust.verifyRouteScopedApprovals(cmd, conf, cmd.Attempt, logical)
}

func verifyScopedMigrationFences(ctx context.Context, st store.MVCCStore) error {
	fixed, err := kv.MigrationVersionIdentityEnabled(ctx, st)
	if err != nil || !fixed {
		return errors.Join(kv.ErrVersionCASUnavailable, err)
	}
	fenced, err := kv.CommitTSFenceEnabled(ctx, st)
	if err != nil || !fenced {
		return errors.Join(kv.ErrVersionCASUnavailable, err)
	}
	return nil
}

func scopedMigrationProposalCut(st scopedMigrationActivationStore, engine raftengine.Engine) (uint64, error) {
	applied, known, err := st.LastAppliedIndex()
	if err != nil {
		return 0, errors.WithStack(err)
	}
	status := engine.Status()
	if !known || status.AppliedIndex != applied || status.LastLogIndex != applied || status.PendingConfChange {
		return 0, errors.WithStack(kv.ErrMigrationActivationCutChanged)
	}
	return applied, nil
}

func checkMigrationDrainReplacement(ctx context.Context, st store.MigrationDrainInventoryStore, catalogIndex uint64) error {
	previous, err := st.ReadMigrationDrainInventory(ctx)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	if previous.CatalogIndex > catalogIndex {
		return errors.WithStack(kv.ErrMigrationActivationCutChanged)
	}
	return nil
}

func verifyPublishedMigrationDrain(ctx context.Context, st scopedMigrationActivationStore, engine raftengine.Engine, p kv.MigrationDrainPublication) error {
	cut, err := scopedMigrationProposalCut(st, engine)
	if err != nil || cut != p.Inventory.Index {
		return errors.Join(kv.ErrMigrationActivationCutChanged, err)
	}
	inventory, err := st.ReadMigrationDrainInventory(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	attempt, err := inventory.ActivationAttempt()
	if err != nil || attempt != p.Activation.Attempt {
		return errors.Join(kv.ErrMigrationActivationCutChanged, err)
	}
	return nil
}

func applyScopedMigrationProposal(ctx context.Context, rt *clusterbootstrap.GroupRuntime, proposer raftengine.Proposer, frame []byte) error {
	result, err := proposeMVCCActivationPayload(ctx, rt, proposer, frame)
	if err != nil || result == nil {
		return errors.Join(kv.ErrMigrationActivationCutChanged, err)
	}
	if applyErr, ok := result.Response.(error); ok {
		return errors.WithStack(applyErr)
	}
	return nil
}
