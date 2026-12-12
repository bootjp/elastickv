package clusterbootstrap

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/cockroachdb/errors"
)

// Keep the accepted leader signature outside the replaceable FSM. The grant
// authorizes a transport session only while its original owner is live. Here
// it attests only to the exact policy and applied add witnessed by the leader.
const snapshotGrantFile = "learner-snapshot-grant.v1"

type snapshotGrantOwner struct {
	*mvccLearnerGrantOwner
	dir string
	mu  sync.Mutex
}

func (g *snapshotGrantOwner) AcceptGrant(ctx context.Context, attempt peersession.GrantAttempt, nonce peersession.Nonce, request, grant []byte) (peersession.GrantClaims, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	claims, err := g.mvccLearnerGrantOwner.AcceptGrant(ctx, attempt, nonce, request, grant)
	if err != nil {
		return claims, err
	}
	return claims, storeSnapshotGrant(g.dir, grant)
}

func storeSnapshotGrant(dir string, raw []byte) error {
	f, err := os.CreateTemp(dir, ".learner-grant-*")
	if err != nil {
		return errors.WithStack(err)
	}
	defer os.Remove(f.Name())
	_, err = f.Write(raw)
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), filepath.Join(dir, snapshotGrantFile)); err != nil {
		return errors.WithStack(err)
	}
	return syncActivationSlotDirectory(dir)
}

func (spec *GroupBootstrapSpec) readSnapshotGrant(baseline raftbootstrap.Configuration) (learnerGrantRecord, error) {
	var zero learnerGrantRecord
	root, err := os.OpenRoot(spec.Dir)
	if err != nil {
		return zero, errors.WithStack(err)
	}
	defer root.Close()
	info, err := root.Lstat(snapshotGrantFile)
	if err != nil || !info.Mode().IsRegular() || info.Size() > raftbootstrap.MaxFileSize {
		return zero, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	f, err := root.Open(snapshotGrantFile)
	if err != nil {
		return zero, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, raftbootstrap.MaxFileSize+1))
	if err != nil || len(raw) > raftbootstrap.MaxFileSize {
		return zero, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return verifySnapshotGrant(raw, baseline)
}

func verifySnapshotGrant(raw []byte, baseline raftbootstrap.Configuration) (learnerGrantRecord, error) {
	var zero learnerGrantRecord
	var envelope signedLearnerRecord
	var routing struct{ Route learnerGrantRoute }
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return zero, errors.WithStack(err)
	}
	if err := json.Unmarshal(envelope.Body, &routing); err != nil {
		return zero, errors.WithStack(err)
	}
	if !grantVoter(baseline, routing.Route.Leader) {
		return zero, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return decodeLearnerRecord[learnerGrantRecord](raw, routing.Route.Leader.Key)
}

func (spec *GroupBootstrapSpec) validateLearnerGrantPolicy(rows kv.BootstrapMetadataReader, prepared kv.PreparedBootstrapActivation, p raftbootstrap.PolicyRecord, cut etcd.SnapshotCut, enrollment *raftengine.LearnerSnapshotRequest) error {
	g, err := spec.readSnapshotGrant(prepared.Probe.Configuration)
	if err != nil {
		return err
	}
	if enrollment != nil && *enrollment != g.Add.Request {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if err := spec.validateSnapshotGrant(g, prepared, p, cut); err != nil {
		return err
	}
	if err := spec.validateLearnerIntentFloor(p); err != nil {
		return err
	}
	add, err := readLearnerAddRow(rows, p.Identity, g.Add.Request.AddedIndex)
	if err != nil {
		return err
	}
	signed, err := json.Marshal(g.Add)
	if err != nil || !bytes.Equal(add, signed) {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}

func (spec *GroupBootstrapSpec) validateLearnerIntentFloor(p raftbootstrap.PolicyRecord) error {
	if spec.Files == nil {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	intent, present, err := spec.Files.LoadIntent()
	if err != nil || !present || intent.Identity != p.Identity || intent.Floor.ActivationIndex != p.ActivationIndex || intent.Floor.Generation > p.Generation {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}

func (spec *GroupBootstrapSpec) validateSnapshotGrant(g learnerGrantRecord, prepared kv.PreparedBootstrapActivation, p raftbootstrap.PolicyRecord, cut etcd.SnapshotCut) error {
	policy, err := raftbootstrap.PolicyDigest(p)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := equalLearnerConfiguration(g.Configuration, p.Configuration); err != nil {
		return err
	}
	if p.LastConfigurationIndex > cut.Index || g.Policy != policy ||
		(cut.Term != 0 && g.Add.Entry.Term > cut.Term) ||
		!learnerRequestMatches(g.Add.Request, spec.Config.Local.Member, p.Identity) ||
		!spec.snapshotGrantMembershipMatches(g, prepared, p) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if !slices.Contains(p.TerminalOperations, raftbootstrap.TerminalMembershipOperation{ID: g.Add.Change.ID, Member: g.Add.Request.Peer, Outcome: raftbootstrap.MembershipCompleted}) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return nil
}

func (spec *GroupBootstrapSpec) snapshotGrantMembershipMatches(g learnerGrantRecord, prepared kv.PreparedBootstrapActivation, p raftbootstrap.PolicyRecord) bool {
	return g.Route.Group == p.Identity.Group && g.Route.Leader.Cluster == p.Identity.Cluster &&
		g.Route.Candidate == spec.Config.Local && g.Preparation == prepared.ManifestDigest &&
		g.Floor == (raftbootstrap.Floor{ActivationIndex: p.ActivationIndex, Generation: p.Generation}) &&
		g.matchesAppliedAdd() && g.validPosition(g.Add.Request.AddedIndex) &&
		grantLearner(p.Configuration, spec.Config.Local) && grantVoter(p.Configuration, g.Route.Leader)
}

func readLearnerAddRow(rows kv.BootstrapMetadataReader, id raftbootstrap.Identity, index uint64) ([]byte, error) {
	key, err := raftbootstrap.ReceiptKeyAt(id, index)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	raw, err := rows.ReadRaftControlMetadata(context.Background(), key)
	return raw, errors.WithStack(err)
}

func equalLearnerConfiguration(a, b raftbootstrap.Configuration) error {
	left, err := raftbootstrap.ConfigurationDigest(a)
	if err != nil {
		return errors.WithStack(err)
	}
	right, err := raftbootstrap.ConfigurationDigest(b)
	if err != nil || left != right {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}

func equalLearnerPolicy(want, got raftbootstrap.PolicyRecord) error {
	a, err := raftbootstrap.PolicyDigest(want)
	if err != nil {
		return errors.WithStack(err)
	}
	b, err := raftbootstrap.PolicyDigest(got)
	if err != nil || a != b {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}
