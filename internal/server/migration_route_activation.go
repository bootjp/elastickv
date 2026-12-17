package server

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"slices"
	"time"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

func (t mvccActivationTrust) routeDigest() [32]byte {
	// encoding/json orders member keys. Bind the capability to the exact
	// drain decoder revision as well as the group, lineage and public keys.
	raw, err := json.Marshal(t)
	if err != nil {
		return [32]byte{}
	}
	manifest := store.RouteScopedMigrationManifest()
	prefix := append([]byte("elastickv/route-v4/drain-5-confirmed-roster\x00"), manifest[:]...)
	return sha256.Sum256(append(prefix, raw...))
}

func signRouteRequest(dir string, group, member uint64, keyPath string, out io.Writer) error {
	trust, err := loadMVCCActivationTrust(dir, group)
	if err != nil || trust == nil {
		return errors.Join(kv.ErrMVCCActivationUnauthorized, err)
	}
	var r kv.RouteDrainRequest
	if err := readMVCCActivationArtifact(dir, group, "route-v4", &r); err != nil {
		return err
	}
	key, err := readMVCCActivationSigningKey(keyPath)
	if err != nil {
		return err
	}
	if err := trust.signRoute(&r, member, key); err != nil {
		return err
	}
	return errors.WithStack(json.NewEncoder(out).Encode(r))
}

func (t mvccActivationTrust) checkRouteSigner(cmd kv.RouteScopedMigrationActivation, member uint64, key ed25519.PrivateKey) error {
	if cmd.Manifest != kv.RouteScopedMigrationManifest() || len(key) != ed25519.PrivateKeySize {
		return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	public, ok := key.Public().(ed25519.PublicKey)
	if !ok || cmd.Group != t.Group || cmd.Lineage != t.Lineage || !public.Equal(ed25519.PublicKey(t.Members[member])) {
		return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	if !slices.Contains(cmd.Configuration.Voters, member) && !slices.Contains(cmd.Configuration.Learners, member) {
		return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	return nil
}

func (t mvccActivationTrust) signRoute(r *kv.RouteDrainRequest, member uint64, key ed25519.PrivateKey) error {
	cmd := r.Activation
	if err := t.checkRouteSigner(cmd, member, key); err != nil {
		return err
	}
	cmd.Authorization = nil
	frame, err := kv.MarshalRouteScopedMigrationActivation(cmd)
	if err != nil {
		return errors.WithStack(err)
	}
	auth, err := appendMemberApproval(r.Activation.Authorization, member, key, routeScopedActivationStatement(frame, member))
	if err != nil {
		return err
	}
	candidate := *r
	candidate.Activation.Authorization = auth
	if _, err := candidate.MarshalFrame(); err != nil {
		return errors.WithStack(err)
	}
	*r = candidate
	return nil
}

// Only a separately provisioned, signed request enables this transition.
// A missed publication index requires a fresh inventory and fresh approvals.
func watchRouteActivation(ctx context.Context, rt *clusterbootstrap.GroupRuntime, p raftengine.Proposer, dir string) error {
	trust, err := loadMVCCActivationTrust(dir, rt.Spec.ID)
	if err != nil || trust == nil {
		return err
	}
	tick := time.NewTicker(mvccActivationPollInterval)
	defer tick.Stop()
	last := ""
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
		done, err := pollRouteRequest(ctx, rt, p, dir, trust)
		if done {
			return nil
		}
		if err != nil && ctx.Err() == nil && last != err.Error() {
			last = err.Error()
			slog.Warn("V4 activation request rejected", "group_id", trust.Group, "error", err)
		}
	}
}

func pollRouteRequest(ctx context.Context, rt *clusterbootstrap.GroupRuntime, p raftengine.Proposer, dir string, trust *mvccActivationTrust) (bool, error) {
	if engine := rt.SnapshotEngine(); engine == nil || engine.State() != raftengine.StateLeader {
		return false, nil
	}
	attempt, cancel := context.WithTimeout(ctx, mvccActivationProposalTimeout)
	defer cancel()
	return submitRouteRequest(attempt, rt, p, dir, trust)
}

func submitRouteRequest(ctx context.Context, rt *clusterbootstrap.GroupRuntime, p raftengine.Proposer, dir string, trust *mvccActivationTrust) (bool, error) {
	var req kv.RouteDrainRequest
	if err := readMVCCActivationArtifact(dir, trust.Group, "route-v4", &req); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	engine := rt.SnapshotEngine()
	native, ok := engine.(interface {
		NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool)
	})
	if !ok || rt.BootstrapDomain == nil || rt.VersionCASAdmission == nil {
		return false, errors.WithStack(kv.ErrVersionCASUnavailable)
	}
	conf, _, ready := native.NativeConfigurationSnapshot()
	if !ready {
		return false, errors.WithStack(kv.ErrVersionCASUnavailable)
	}
	payload, done, err := kv.NextRouteActivationFrame(ctx, rt.Store, req)
	if done || err != nil {
		return done, errors.WithStack(err)
	}
	if err := trust.verifyRouteScopedApprovals(req.Activation, conf, req.Activation.Attempt, req.Activation.LogicalActivation); err != nil {
		return false, err
	}
	return false, submitRouteFrames(ctx, rt, p, req, payload, trust.routeDigest())
}

func submitRouteFrames(ctx context.Context, rt *clusterbootstrap.GroupRuntime, p raftengine.Proposer, req kv.RouteDrainRequest, payload []byte, digest [32]byte) error {
	live, ok := rt.SnapshotEngine().(interface{ RouteV4TrustDigest() [32]byte })
	if !ok || digest == [32]byte{} || live.RouteV4TrustDigest() != digest {
		return errors.WithStack(kv.ErrVersionCASUnavailable)
	}
	ctx = raftengine.WithRoutePreflight(ctx)
	if err := proposeRouteFrame(ctx, rt, p, payload); err != nil {
		return err
	}
	next, done, err := kv.NextRouteActivationFrame(ctx, rt.Store, req)
	if err != nil || done {
		return errors.WithStack(err)
	}
	return proposeRouteFrame(ctx, rt, p, next)
}

func proposeRouteFrame(ctx context.Context, rt *clusterbootstrap.GroupRuntime, p raftengine.Proposer, payload []byte) error {
	owned, op, err := rt.BootstrapDomain.Admission.Begin(ctx, raftadmission.Data)
	if err != nil {
		return errors.WithStack(err)
	}
	admitted, err := rt.VersionCASAdmission(owned)
	if err != nil {
		op.CancelAndJoin()
		return errors.WithStack(err)
	}
	result, err := p.Propose(admitted, payload)
	if err != nil {
		op.CancelAndJoin()
		return errors.WithStack(err)
	}
	if err := op.Finish(); err != nil {
		return errors.WithStack(err)
	}
	if result == nil || result.CommitIndex == 0 || result.Response != nil {
		return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	return nil
}
