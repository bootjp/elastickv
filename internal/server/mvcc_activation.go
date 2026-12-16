package server

import (
	"cmp"
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
)

const mvccActivationDirEnv = "ELASTICKV_MVCC_ACTIVATION_DIR"
const maxMVCCActivationArtifactBytes = 1 << 20
const mvccActivationPollInterval = 2 * time.Second
const mvccActivationProposalTimeout = 5 * time.Second

// The activation public keys are provisioned identically on the compatibility
// release, with one independent key per voter and learner. Each approval signs
// the exact stable configuration and attests that the signer supports logical
// MVCC apply and that its legacy history jobs are drained.
type mvccActivationTrust struct {
	Group   uint64
	Lineage [16]byte
	Members map[uint64][]byte
}

type mvccActivationApproval struct {
	Member    uint64
	Signature []byte
}

func readMVCCActivationArtifact(dir string, group uint64, suffix string, dst any) error {
	path := filepath.Join(dir, fmt.Sprintf("group-%d.%s.json", group, suffix))
	file, err := atomicdir.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return errors.WithStack(err)
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	if !stat.Mode().IsRegular() || stat.Size() > maxMVCCActivationArtifactBytes {
		return errors.New("invalid MVCC activation artifact")
	}
	b, err := io.ReadAll(io.LimitReader(file, maxMVCCActivationArtifactBytes+1))
	if err != nil {
		return errors.WithStack(err)
	}
	if len(b) > maxMVCCActivationArtifactBytes {
		return errors.New("MVCC activation artifact exceeds size limit")
	}
	return errors.WithStack(json.Unmarshal(b, dst))
}

func loadMVCCActivationTrust(dir string, group uint64) (*mvccActivationTrust, error) {
	if dir == "" {
		return nil, nil
	}
	if !filepath.IsAbs(dir) {
		return nil, errors.New("MVCC activation directory must be an absolute path")
	}
	var trust mvccActivationTrust
	if err := readMVCCActivationArtifact(dir, group, "trust", &trust); err != nil {
		if os.IsNotExist(errors.UnwrapAll(err)) {
			return nil, nil
		}
		return nil, err
	}
	if trust.Group != group || trust.Lineage == [16]byte{} || len(trust.Members) == 0 {
		return nil, errors.New("MVCC activation trust does not identify the group and lineage")
	}
	if err := validateMVCCActivationKeys(trust.Members); err != nil {
		return nil, err
	}
	return &trust, nil
}

func validateMVCCActivationKeys(members map[uint64][]byte) error {
	seen := make(map[[ed25519.PublicKeySize]byte]bool, len(members))
	for id, key := range members {
		if id == 0 || len(key) != ed25519.PublicKeySize || seen[[ed25519.PublicKeySize]byte(key)] {
			return errors.New("MVCC activation trust requires a distinct key for each member")
		}
		seen[[ed25519.PublicKeySize]byte(key)] = true
	}
	return nil
}

func (t mvccActivationTrust) authorize(_ context.Context, cmd kv.MVCCActivationCommand) error {
	if !t.matchesMVCCActivationGroup(cmd) {
		return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	return t.verifyMemberApprovals(cmd.Configuration, cmd.Authorization, func(id uint64) ([]byte, error) {
		return mvccActivationStatement(cmd, id)
	})
}

// The expected attempt and logical activation must come from the local durable cut.
func (t mvccActivationTrust) verifyRouteScopedApprovals(cmd kv.RouteScopedMigrationActivation, actual raftengine.NativeConfiguration, attempt [32]byte, logical store.MVCCActivation) error {
	if cmd.Attempt != attempt || cmd.LogicalActivation != logical {
		return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	if cmd.Group != t.Group || cmd.Lineage != t.Lineage || !kv.MVCCActivationConfigurationMatches(cmd.Configuration, actual) {
		return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	authorization := cmd.Authorization
	cmd.Authorization = nil
	frame, err := kv.MarshalRouteScopedMigrationActivation(cmd)
	if err != nil {
		return errors.Wrap(err, "marshal unsigned route-scoped migration activation")
	}
	return t.verifyMemberApprovals(cmd.Configuration, authorization, func(id uint64) ([]byte, error) {
		return routeScopedActivationStatement(frame, id), nil
	})
}

func routeScopedActivationStatement(unsignedFrame []byte, member uint64) []byte {
	statement := binary.BigEndian.AppendUint64([]byte("elastickv/migration/route-scoped/v4\x00"), member)
	return append(statement, unsignedFrame...)
}

func (t mvccActivationTrust) verifyMemberApprovals(conf raftengine.NativeConfiguration, authorization []byte, statement func(uint64) ([]byte, error)) error {
	var approvals []mvccActivationApproval
	if err := json.Unmarshal(authorization, &approvals); err != nil {
		return errors.Join(kv.ErrMVCCActivationUnauthorized, err)
	}
	ids := append(slices.Clone(conf.Voters), conf.Learners...)
	slices.Sort(ids)
	if len(ids) != len(approvals) || len(ids) != len(conf.Members) {
		return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	for i, id := range ids {
		if !matchesMVCCActivationMember(conf.Members[i], ids, i) {
			return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
		}
		if err := t.verifyApproval(statement, id, approvals[i]); err != nil {
			return err
		}
	}
	return nil
}

func matchesMVCCActivationMember(member raftengine.NativeConfigurationMember, ids []uint64, index int) bool {
	id := ids[index]
	return id != 0 && (index == 0 || ids[index-1] != id) && member.ID == id && member.Address != ""
}

func (t mvccActivationTrust) matchesMVCCActivationGroup(cmd kv.MVCCActivationCommand) bool {
	conf := cmd.Configuration
	return cmd.Group == t.Group && cmd.Lineage == t.Lineage && conf.Index != 0 && len(conf.Voters) != 0 &&
		len(conf.VotersOutgoing) == 0 && len(conf.LearnersNext) == 0 && !conf.AutoLeave
}

func (t mvccActivationTrust) verifyApproval(signingBytes func(uint64) ([]byte, error), id uint64, approval mvccActivationApproval) error {
	key := t.Members[id]
	if len(key) != ed25519.PublicKeySize || approval.Member != id {
		return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	statement, err := signingBytes(id)
	if err != nil {
		return err
	}
	if !ed25519.Verify(ed25519.PublicKey(key), statement, approval.Signature) {
		return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	return nil
}

func (t mvccActivationTrust) authorizeLearnerCompletion(_ context.Context, proof raftengine.LearnerSnapshotCompletion) error {
	key := t.Members[proof.Request.Peer]
	if proof.Request.Group != t.Group || proof.Request.Lineage != t.Lineage || len(key) != ed25519.PublicKeySize {
		return errors.WithStack(kv.ErrMVCCLearnerCompletion)
	}
	statement, err := kv.MVCCLearnerCompletionSigningBytes(proof)
	if err != nil {
		return errors.WithStack(err)
	}
	if !ed25519.Verify(ed25519.PublicKey(key), statement, proof.Signature) {
		return errors.WithStack(kv.ErrMVCCLearnerCompletion)
	}
	return nil
}

func mvccActivationStatement(cmd kv.MVCCActivationCommand, member uint64) ([]byte, error) {
	cmd.Authorization = nil
	body, err := json.Marshal(cmd)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	statement := binary.BigEndian.AppendUint64([]byte("elastickv/mvcc/logical-apply-and-history-drained/v1\x00"), member)
	return append(statement, body...), nil
}

func dispatchSignMVCCActivation(args []string, output, diagnostics io.Writer) error {
	flags := flag.NewFlagSet("sign-mvcc-activation", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	dir := flags.String("activation-dir", "", "Directory containing the group trust and request files")
	group := flags.Uint64("group", 0, "Raft data group ID")
	raftID := flags.String("raft-id", "", "Raft member ID to attest")
	keyPath := flags.String("signing-key", "", "Private PKCS#8 PEM Ed25519 signing key")
	drained := flags.Bool("legacy-history-drained", false, "Attest compatibility and completion of legacy history jobs")
	route := flags.Bool("route-v4", false, "Sign a group route-v4 request after verifying the fenced drain inventory")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return errors.WithStack(err)
	}
	if *dir == "" || *raftID == "" || *keyPath == "" || !*drained || flags.NArg() != 0 {
		return errors.New("sign-mvcc-activation requires activation directory, Raft ID, signing key and history-drain attestation")
	}
	if *route {
		return signRouteRequest(*dir, *group, raftengine.DeriveNodeID(*raftID), *keyPath, output)
	}
	return signMVCCActivation(*dir, *group, raftengine.DeriveNodeID(*raftID), *keyPath, output)
}

func signMVCCActivation(dir string, group, member uint64, keyPath string, output io.Writer) error {
	trust, err := loadMVCCActivationTrust(dir, group)
	if err != nil || trust == nil {
		return errors.Join(kv.ErrMVCCActivationUnauthorized, err)
	}
	var cmd kv.MVCCActivationCommand
	if err := readMVCCActivationArtifact(dir, group, "request", &cmd); err != nil {
		return err
	}
	key, err := readMVCCActivationSigningKey(keyPath)
	if err != nil {
		return err
	}
	if err := trust.addApproval(&cmd, member, key); err != nil {
		return err
	}
	return errors.WithStack(json.NewEncoder(output).Encode(cmd))
}

func readMVCCActivationSigningKey(path string) (ed25519.PrivateKey, error) {
	file, err := atomicdir.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Size() > maxMVCCActivationArtifactBytes {
		return nil, errors.New("MVCC activation signing key must be a private regular file")
	}
	body, err := io.ReadAll(io.LimitReader(file, maxMVCCActivationArtifactBytes+1))
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(body) > maxMVCCActivationArtifactBytes {
		return nil, errors.New("MVCC activation signing key exceeds size limit")
	}
	return parseMVCCActivationSigningKey(body)
}

func parseMVCCActivationSigningKey(body []byte) (ed25519.PrivateKey, error) {
	block, rest := pem.Decode(body)
	if block == nil || block.Type != "PRIVATE KEY" || len(rest) != 0 {
		return nil, errors.New("expected a PKCS#8 MVCC activation key")
	}
	privateKey, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	key, ok := privateKey.(ed25519.PrivateKey)
	if !ok {
		return nil, errors.New("MVCC activation key must be Ed25519")
	}
	return key, nil
}

func (t mvccActivationTrust) addApproval(cmd *kv.MVCCActivationCommand, member uint64, key ed25519.PrivateKey) error {
	conf := cmd.Configuration
	public, ok := key.Public().(ed25519.PublicKey)
	if !ok || cmd.Group != t.Group || cmd.Lineage != t.Lineage || !public.Equal(ed25519.PublicKey(t.Members[member])) ||
		(!slices.Contains(conf.Voters, member) && !slices.Contains(conf.Learners, member)) {
		return errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	statement, err := mvccActivationStatement(*cmd, member)
	if err != nil {
		return err
	}
	cmd.Authorization, err = appendMemberApproval(cmd.Authorization, member, key, statement)
	return err
}

func appendMemberApproval(previous []byte, member uint64, key ed25519.PrivateKey, statement []byte) ([]byte, error) {
	var approvals []mvccActivationApproval
	if len(previous) != 0 {
		if err := json.Unmarshal(previous, &approvals); err != nil {
			return nil, errors.WithStack(err)
		}
	}
	approvals = slices.DeleteFunc(approvals, func(a mvccActivationApproval) bool { return a.Member == member })
	approvals = append(approvals, mvccActivationApproval{Member: member, Signature: ed25519.Sign(key, statement)})
	slices.SortFunc(approvals, func(a, b mvccActivationApproval) int { return cmp.Compare(a.Member, b.Member) })
	raw, err := json.Marshal(approvals)
	return raw, errors.WithStack(err)
}

func submitMVCCActivation(ctx context.Context, runtime *clusterbootstrap.GroupRuntime, proposer raftengine.Proposer, dir string, trust *mvccActivationTrust) (bool, error) {
	activation, ok := runtime.Store.(store.MVCCActivationStore)
	if !ok {
		return false, errors.WithStack(store.ErrNotSupported)
	}
	if _, exists, err := activation.ReadMVCCActivation(ctx); exists || err != nil {
		return exists, errors.WithStack(err)
	}
	engine := runtime.SnapshotEngine()
	configuration, ok := engine.(interface {
		NativeConfigurationSnapshot() (raftengine.NativeConfiguration, uint64, bool)
	})
	if !ok || engine.State() != raftengine.StateLeader {
		return false, nil
	}
	cmd, present, err := pendingMVCCActivationCommand(dir, trust.Group)
	if err != nil || !present {
		return false, err
	}
	if err := trust.authorize(ctx, cmd); err != nil {
		return false, err
	}
	native, _, authoritative := configuration.NativeConfigurationSnapshot()
	if !matchesAuthoritativeMVCCConfiguration(cmd, native, authoritative) {
		return false, errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	return proposeMVCCActivation(ctx, runtime, proposer, cmd)
}

func matchesAuthoritativeMVCCConfiguration(cmd kv.MVCCActivationCommand, native raftengine.NativeConfiguration, authoritative bool) bool {
	return authoritative && kv.MVCCActivationConfigurationMatches(cmd.Configuration, native)
}

func pendingMVCCActivationCommand(dir string, group uint64) (kv.MVCCActivationCommand, bool, error) {
	var cmd kv.MVCCActivationCommand
	err := readMVCCActivationArtifact(dir, group, "request", &cmd)
	if errors.Is(err, os.ErrNotExist) {
		return cmd, false, nil
	}
	return cmd, err == nil, err
}

func proposeMVCCActivation(ctx context.Context, runtime *clusterbootstrap.GroupRuntime, proposer raftengine.Proposer, cmd kv.MVCCActivationCommand) (bool, error) {
	payload, err := kv.MarshalMVCCActivationCommand(cmd)
	if err != nil {
		return false, errors.WithStack(err)
	}
	result, err := proposeMVCCActivationPayload(ctx, runtime, proposer, payload)
	if err != nil {
		return false, errors.WithStack(err)
	}
	if result == nil {
		return false, errors.WithStack(kv.ErrMVCCActivationUnauthorized)
	}
	if err, ok := result.Response.(error); ok {
		return false, errors.WithStack(err)
	}
	_, committed := result.Response.(store.MVCCActivation)
	return committed, nil
}

func proposeMVCCActivationPayload(ctx context.Context, runtime *clusterbootstrap.GroupRuntime,
	proposer raftengine.Proposer, payload []byte,
) (*raftengine.ProposalResult, error) {
	if runtime.BootstrapDomain == nil {
		result, err := proposer.ProposeAdmin(ctx, payload)
		return result, errors.WithStack(err)
	}
	owned, op, err := runtime.BootstrapDomain.Admission.BeginMVCCActivation(ctx, runtime.Spec.ID, payload)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	result, err := proposer.ProposeAdmin(owned, payload)
	if err != nil {
		op.CancelAndJoin()
		return nil, errors.WithStack(err)
	}
	if err := op.Finish(); err != nil {
		return nil, errors.WithStack(err)
	}
	return result, nil
}

func startMVCCActivationWatchers(ctx context.Context, eg *errgroup.Group, runtimes []*clusterbootstrap.GroupRuntime, groups map[uint64]*kv.ShardGroup) {
	dir := os.Getenv(mvccActivationDirEnv)
	if dir == "" {
		return
	}
	for _, rt := range runtimes {
		if rt != nil && rt.Store != nil {
			proposer := proposerForGroup(rt, groups)
			if proposer != nil {
				eg.Go(func() error { return watchMVCCActivation(ctx, rt, proposer, dir) })
				if rt.VersionCASAdmission != nil && rt.BootstrapDomain != nil {
					eg.Go(func() error { return watchRouteActivation(ctx, rt, proposer, dir) })
				}
			}
		}
	}
}

func watchMVCCActivation(ctx context.Context, runtime *clusterbootstrap.GroupRuntime, proposer raftengine.Proposer, dir string) error {
	trust, err := loadMVCCActivationTrust(dir, runtime.Spec.ID)
	if err != nil || trust == nil {
		return err
	}
	tick := time.NewTicker(mvccActivationPollInterval)
	defer tick.Stop()
	lastError := ""
	for {
		attempt, cancel := context.WithTimeout(ctx, mvccActivationProposalTimeout)
		done, err := submitMVCCActivation(attempt, runtime, proposer, dir, trust)
		cancel()
		if done {
			return nil
		}
		if err != nil && err.Error() != lastError && ctx.Err() == nil {
			lastError = err.Error()
			slog.Warn("MVCC activation request rejected", "group_id", trust.Group, "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}
