package clusterbootstrap

import (
	"context"
	"encoding/json"
	"io"
	"slices"
	"sync"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
)

type bootstrapStartupFactory = func(raftengine.FactoryConfig, *etcd.GRPCTransport) (*etcd.BootstrapStartup, error)

// The parent supplies the exact public method list for this shared listener.
func newBootstrapStartupForGroup(config *BootstrapPeerConfig, files *raftbootstrap.Store, intent raftbootstrap.Intent, st store.MVCCStore, publicMethods []string, domains ...*BootstrapDomain) bootstrapStartupFactory {
	return newBootstrapStartupForGroupWithLearner(config, files, intent, st, publicMethods, nil, domains...)
}

func newBootstrapStartupForGroupWithLearner(config *BootstrapPeerConfig, files *raftbootstrap.Store, intent raftbootstrap.Intent, st store.MVCCStore, publicMethods []string, learner *etcd.WALIdentity, domains ...*BootstrapDomain) bootstrapStartupFactory {
	publicMethods = slices.Clone(publicMethods)
	return func(cfg raftengine.FactoryConfig, transport *etcd.GRPCTransport) (*etcd.BootstrapStartup, error) {
		identity, err := bootstrapRuntimeIdentity(config, files, intent, st, cfg, transport, learner)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		if len(domains) != 1 || domains[0] == nil {
			return nil, errors.New("protected startup requires the process-wide admission arbiter")
		}
		domain := domains[0]
		spec := &GroupBootstrapSpec{Config: config, Files: files, Intent: intent, Dir: cfg.DataDir, Domain: domain, LearnerRecovery: learner}
		grants := newMVCCLearnerGrantOwner(domain, cfg, config, identity)
		if err := spec.bindCheckpoint(cfg.StateMachine, identity, grants); err != nil {
			return nil, err
		}
		admission := domain.Admission
		sessionConfig := peersession.Config{
			Local: config.Local, Provisioned: config.Provisions, Versions: intent.Minimum,
			PublicMethods: publicMethods,
			MethodFactory: func(owner *peersession.Owner) ([]peersession.Method, error) {
				methods := append(etcd.PeerSessionMethodsForOwner(cfg.GroupID, owner), BootstrapSharedGRPCMethods(cfg.GroupID)...)
				methods = append(methods, TTLInlinePeerMethod(cfg.GroupID), slotPeerMethod(cfg.GroupID))
				return append(methods, TimestampAdmissionPeerMethods(cfg.GroupID)...), nil
			},
		}
		if grants != nil {
			sessionConfig.Grants = &snapshotGrantOwner{mvccLearnerGrantOwner: grants, dir: cfg.DataDir}
		}
		owner, err := peersession.NewOwner(sessionConfig)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		options, nodes, err := attachBootstrapSessionOwner(owner, grants, config, domain, transport, cfg.GroupID)
		if err != nil {
			owner.Close()
			return nil, err
		}
		domain.registerActivation(cfg.GroupID, config.Activation)
		var mu sync.Mutex
		validate := func(state etcd.RecoveredState) error {
			return validateBootstrapRecovery(spec, st, cfg.StateMachine, identity, state)
		}
		return &etcd.BootstrapStartup{
			BeforeAdmissionChange: func(entry raftengine.AppliedEntryIdentity, payload []byte) error {
				return spec.recordCommittedActivation(identity, entry, payload)
			},
			ValidateReceivedSnapshot: func(peers []etcd.Peer, cut etcd.SnapshotCut, payload io.Reader) error {
				return spec.validateActivationImage(peers, cut, payload, identity, st, spec.snapshotCipher())
			},
			ValidateRecovered: validate,
			NativeAdmission:   admission,
			NativeIdentity:    &identity, ServerOptions: options, Register: func(reg grpc.ServiceRegistrar) { owner.Register(reg); registerSlotService(reg, domain, cfg.GroupID) }, Close: owner.Close,
			EngineOpened: func(engine *etcd.Engine) {
				if grants != nil {
					grants.engine.Store(engine)
				}
			},
			ProtectedLearnerCandidate: protectedLearnerCandidate(config, nodes),
			PublicReady: func() bool {
				return bootstrapPublicReady(admission, owner, cfg.GroupID)
			},
			AdmissionChanged: func() {
				mu.Lock()
				defer mu.Unlock()
				owner.SuspendGroup(cfg.GroupID)
			},
			RecoveredAdmission: recoveredBootstrapRuntime(&mu, cfg, domain, owner, grants, spec, st, identity),
		}, nil
	}
}

func recoveredBootstrapRuntime(mu *sync.Mutex, cfg raftengine.FactoryConfig, domain *BootstrapDomain,
	owner *peersession.Owner, grants *mvccLearnerGrantOwner, spec *GroupBootstrapSpec, st store.MVCCStore,
	identity etcd.WALIdentity,
) func(etcd.RecoveredState) error {
	return func(state etcd.RecoveredState) error {
		mu.Lock()
		defer mu.Unlock()
		if grants != nil {
			if request := state.MVCCLearnerEnrollment(); request.Peer != 0 {
				grants.enrollment.Store(&request)
			} else {
				grants.enrollment.Store(nil)
			}
		}
		if _, _, waiting := state.WaitingMVCCLearner(); waiting {
			err := publishMVCCWaitingLearner(domain.Admission, owner, spec.Files, spec.Intent, spec.Config.Local, identity, state)
			if err != nil {
				domain.Admission.LatchFatal(err)
				owner.Close()
			}
			return err
		}
		if err := reconcileBootstrapRuntime(cfg, domain, owner, spec, st, identity, state); err != nil {
			domain.Admission.LatchFatal(err)
			owner.Close()
			return err
		}
		return domain.Refresh()
	}
}

func attachBootstrapSessionOwner(owner *peersession.Owner, grants *mvccLearnerGrantOwner, config *BootstrapPeerConfig,
	domain *BootstrapDomain, transport *etcd.GRPCTransport, group uint64,
) ([]grpc.ServerOption, map[uint64]peersession.Node, error) {
	options, err := owner.ServerOptions(config.ServerTLS)
	if err != nil {
		return nil, nil, errors.WithStack(err)
	}
	nodes := bootstrapSessionNodes(config, group)
	if err := transport.ConfigurePeerSessions(owner, group, config.ClientTLS, nodes); err != nil {
		return nil, nil, errors.WithStack(err)
	}
	if grants != nil {
		if err := grants.configurePeerTransport(owner, transport); err != nil {
			return nil, nil, err
		}
	}
	return options, nodes, domain.register(group, owner)
}

func reconcileBootstrapRuntime(cfg raftengine.FactoryConfig, domain *BootstrapDomain, owner *peersession.Owner,
	spec *GroupBootstrapSpec, st store.MVCCStore, identity etcd.WALIdentity, state etcd.RecoveredState,
) error {
	if err := installTTLInlineRecoveryProof(context.Background(), cfg.StateMachine, spec, state); err != nil {
		return err
	}
	return publishBootstrapAdmissionRecovery(domain.Admission, owner, spec, st, identity, state,
		domain.encryptionRequest.Configured)
}

func bootstrapPublicReady(admission *raftadmission.Arbiter, owner *peersession.Owner, id uint64) bool {
	group, ok := owner.GroupProjection(id)
	return admission.Stage(id) == peersession.DataReady && ok && group.Stage == peersession.DataReady && group.Pending == peersession.PendingClear
}

// validateBootstrapRecovery reads the installed cut while native admission is
// fenced. In particular, Inspect checks the policy against the local floor
// without repairing that floor or publishing a session projection.
func validateBootstrapRecovery(spec *GroupBootstrapSpec, st store.MVCCStore, sm raftengine.StateMachine, expected etcd.WALIdentity, state etcd.RecoveredState) error {
	if target, ok := sm.(ttlInlineRecoveryTarget); ok && target.TTLInlineCapabilityRecorded() {
		if _, err := probeTTLInlineFence(spec, state); err != nil {
			return errors.Wrap(err, "validate recovered TTL-inline capability")
		}
	}
	policy, err := loadVerifiedBootstrapPolicy(st, expected, state)
	if errors.Is(err, store.ErrKeyNotFound) {
		prepared, err := validatePreparedRecovery(spec.Files, st, expected, state, spec.Config.Activation)
		if err != nil {
			return err
		}
		return validateProvisionedConfiguration(spec, expected, prepared.Probe.Configuration)
	}
	if err != nil {
		return err
	}
	return validateInstalledBootstrapPolicy(spec, st, expected, state, policy)
}

func validateInstalledBootstrapPolicy(spec *GroupBootstrapSpec, st store.MVCCStore, expected etcd.WALIdentity, state etcd.RecoveredState, policy raftbootstrap.PolicyRecord) error {
	if expected.PreparationDigest != (raftbootstrap.Digest{}) {
		if err := validateRecoveredPreparation(spec, st, expected, state, policy); err != nil {
			return err
		}
	}
	if err := validateProvisionedConfiguration(spec, expected, policy.Configuration); err != nil {
		return err
	}
	floor := raftbootstrap.Floor{ActivationIndex: policy.ActivationIndex, Generation: policy.Generation}
	p := raftbootstrap.Policy{Identity: policy.Identity, BaselineDigest: policy.BaselineDigest, Minimum: policy.Minimum, Floor: floor}
	inspection, err := spec.Files.Inspect(raftbootstrap.Evidence{Identity: &expected.Identity, BaselineDigest: &expected.BaselineDigest, RaftState: raftbootstrap.Intact, Policy: &p})
	if err != nil || inspection.Marker != raftbootstrap.MarkerRequired || inspection.Intent == nil {
		return errors.Join(err, raftbootstrap.ErrInconsistent)
	}
	return nil
}

func validateProvisionedConfiguration(spec *GroupBootstrapSpec, expected etcd.WALIdentity, configuration raftbootstrap.Configuration) error {
	provisions := bootstrapSessionNodes(spec.Config, expected.Identity.Group)
	for _, member := range configuration.Members {
		node, ok := provisions[member.ID]
		if !ok || node.Address != member.Address || node.Key != member.PublicKeyDigest {
			return errors.WithStack(raftbootstrap.ErrInconsistent)
		}
	}
	if !bootstrapBaselineHasMember(configuration, expected.NodeID) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return nil
}

func validateRecoveredPreparation(spec *GroupBootstrapSpec, st store.MVCCStore, expected etcd.WALIdentity, state etcd.RecoveredState, policy raftbootstrap.PolicyRecord) error {
	index := policy.ActivationIndex
	metadata, ok := bootstrapRecoveryReader(st, state)
	if !ok {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	prepared, err := kv.ReadPreparedBootstrapActivation(context.Background(), metadata, expected.Identity)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := state.VerifyPreparation(prepared.ManifestDigest); err != nil {
		return errors.WithStack(err)
	}
	published, err := kv.ReadSlotPublication(context.Background(), metadata, expected.Identity)
	if err != nil && !errors.Is(err, store.ErrKeyNotFound) {
		return errors.WithStack(err)
	}
	if err := spec.validatePreparationSource(metadata, expected, state, prepared, policy, published); err != nil {
		return err
	}
	return spec.validateActivationSlot(expected, state, index, published.Proof, func(slot raftbootstrap.EntryIdentity, payload []byte) error {
		if err := kv.ValidateRecoveredActivationReceipt(context.Background(), metadata, prepared, index, slot); err != nil {
			return errors.WithStack(err)
		}
		return spec.rememberSlot(metadata, slot, payload, published.Proof != nil)
	})
}

func (spec *GroupBootstrapSpec) validatePreparationSource(metadata kv.BootstrapMetadataReader, expected etcd.WALIdentity, state etcd.RecoveredState, prepared kv.PreparedBootstrapActivation, policy raftbootstrap.PolicyRecord, published raftbootstrap.ActivationCommand) error {
	if published.Proof != nil {
		if err := validateImageSourceManifest(prepared, expected, published.Manifest); err != nil {
			return err
		}
	}
	if published.Proof == nil {
		if err := spec.validateLocalPreparation(metadata, prepared, expected); err != nil {
			return err
		}
	} else if err := validateBootstrapActivationRequest(spec.Config.Activation, expected); err != nil {
		return err
	}
	if expected.Identity.Group != 0 && !bootstrapBaselineHasMember(prepared.Probe.Configuration, expected.NodeID) {
		if policy.Reservation != nil || published.Proof == nil {
			return errors.WithStack(raftbootstrap.ErrInconsistent)
		}
		request := state.MVCCLearnerEnrollment()
		cut := etcd.SnapshotCut{Index: state.AppliedIndex(), Term: state.HardState().GetTerm()}
		return spec.validateLearnerGrantPolicy(metadata, prepared, policy, cut, &request)
	}
	return spec.validateActivationPolicyGeneration(metadata, prepared, policy, etcd.SnapshotCut{Index: state.AppliedIndex()}, published.Proof != nil)
}

// encryptionConfigured is noderuntime.BootstrapEncryptionRequest.Configured: without it
// the recovered registration is published as not configured.
func publishBootstrapAdmissionRecovery(admission *raftadmission.Arbiter, owner *peersession.Owner, spec *GroupBootstrapSpec, st store.MVCCStore, expected etcd.WALIdentity, state etcd.RecoveredState, encryptionConfigured bool) error {
	files := spec.Files
	ticket, err := admission.Ticket(expected.Identity.Group)
	if err != nil {
		return errors.WithStack(err)
	}
	policy, err := loadVerifiedBootstrapPolicy(st, expected, state)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return PublishPreparedBootstrapRecovery(admission, ticket, owner, files, st, expected, state, spec.Config.Activation)
		}
		return errors.WithStack(err)
	}
	if expected.PreparationDigest != (raftbootstrap.Digest{}) {
		if err := validateRecoveredPreparation(spec, st, expected, state, policy); err != nil {
			return err
		}
	}
	if err := MirrorRecoveredBootstrapFloor(files, policy); err != nil {
		return err
	}
	projection, err := owner.RecoverPolicyProjection(files, expected.Identity.Group, policy, raftbootstrap.Intact)
	if err != nil {
		return errors.WithStack(err)
	}
	// Configured encryption remains closed until independent epoch/wrapper
	// inspection publishes its evidence; process-wide "Done" is not proof.
	registration := raftadmission.RegistrationUnknown
	if !encryptionConfigured {
		registration = raftadmission.RegistrationNotConfigured
	}
	return errors.WithStack(admission.PublishRecoveryWith(ticket, policy, registration,
		func(stage peersession.Stage, generation uint64) (func(), error) {
			projection.Stage, projection.Generation = stage, generation
			return owner.UpdateGroupProjection(projection)
		}))
}

func bootstrapRecoveryReader(st store.MVCCStore, state etcd.RecoveredState) (raftengine.ReceivedSnapshotReader, bool) {
	if reader := state.SelectedSnapshotReader(); reader != nil {
		return reader, true
	}
	reader, ok := st.(raftengine.ReceivedSnapshotReader)
	return reader, ok
}

func loadVerifiedBootstrapPolicy(st store.MVCCStore, expected etcd.WALIdentity, state etcd.RecoveredState) (raftbootstrap.PolicyRecord, error) {
	actual, verified := state.Identity()
	if !verified || actual != expected {
		return raftbootstrap.PolicyRecord{}, errors.WithStack(etcd.ErrWALIdentity)
	}
	reader, ok := bootstrapRecoveryReader(st, state)
	if !ok {
		return raftbootstrap.PolicyRecord{}, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	policy, err := kv.LoadAppliedBootstrapPolicyFrom(context.Background(), reader, expected.Identity, state.AppliedIndex())
	if err != nil {
		return policy, errors.WithStack(err)
	}
	if policy.BaselineDigest != expected.BaselineDigest {
		return policy, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if err := validateBootstrapRecoveredConfiguration(policy, state); err != nil {
		return policy, err
	}
	return policy, nil
}

func validateBootstrapStartupDependencies(files *raftbootstrap.Store, st store.MVCCStore, transport *etcd.GRPCTransport) error {
	// TSO has no MVCC policy projection yet. Do not fabricate recovery evidence.
	if st == nil || files == nil || transport == nil {
		return errors.New("bootstrap startup requires policy store and transport; TSO policy recovery is not implemented")
	}
	return nil
}

func bootstrapSessionNodes(config *BootstrapPeerConfig, group uint64) map[uint64]peersession.Node {
	nodes := make(map[uint64]peersession.Node)
	for _, provision := range config.Provisions {
		if slices.Contains(provision.Groups, group) {
			nodes[provision.Node.Member] = provision.Node
		}
	}
	return nodes
}

func bootstrapLocalMatches(config *BootstrapPeerConfig, intent raftbootstrap.Intent, cfg raftengine.FactoryConfig) bool {
	return config != nil && cfg.LocalID != "" && cfg.GroupID == intent.Identity.Group &&
		config.Local.Cluster == intent.Identity.Cluster && config.Local.Member == etcd.DeriveNodeID(cfg.LocalID) &&
		config.Local.Address == cfg.LocalAddress
}

func validateBootstrapStartup(config *BootstrapPeerConfig, intent raftbootstrap.Intent, cfg raftengine.FactoryConfig) (etcd.WALIdentity, error) {
	var zero etcd.WALIdentity
	if !bootstrapLocalMatches(config, intent, cfg) {
		return zero, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if _, err := raftbootstrap.MarshalIntent(intent); err != nil {
		return zero, errors.WithStack(err)
	}
	known := false
	for _, p := range config.Provisions {
		if p.Node == config.Local && slices.Contains(p.Groups, cfg.GroupID) {
			known = true
		}
	}
	if !known {
		return zero, errors.WithStack(peersession.ErrDenied)
	}
	digest, err := raftbootstrap.ConfigurationDigest(intent.Baseline)
	if err != nil {
		return zero, errors.WithStack(err)
	}
	return etcd.WALIdentity{Identity: intent.Identity, NodeID: config.Local.Member, BaselineDigest: digest}, nil
}

func publishBootstrapRecovery(owner *peersession.Owner, files *raftbootstrap.Store, st store.MVCCStore, expected etcd.WALIdentity, state etcd.RecoveredState, generation uint64) error {
	actual, verified := state.Identity()
	if !verified || actual != expected || generation == 0 {
		return errors.WithStack(etcd.ErrWALIdentity)
	}
	policy, err := kv.LoadAppliedBootstrapPolicy(context.Background(), st, expected.Identity, state.AppliedIndex())
	if err != nil {
		return errors.WithStack(err)
	}
	if policy.BaselineDigest != expected.BaselineDigest {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if err := validateBootstrapRecoveredConfiguration(policy, state); err != nil {
		return err
	}
	return errors.WithStack(owner.PublishRecoveredPolicy(files, expected.Identity.Group, policy, raftbootstrap.Intact, generation))
}

func validateBootstrapRecoveredConfiguration(policy raftbootstrap.PolicyRecord, state etcd.RecoveredState) error {
	conf := state.ConfState()
	if conf == nil || policy.LastConfigurationIndex != state.ConfigurationIndex() {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	configuration := policy.Configuration
	configuration.State = raftbootstrap.ConfState{
		Voters: conf.GetVoters(), VotersOutgoing: conf.GetVotersOutgoing(), Learners: conf.GetLearners(),
		LearnersNext: conf.GetLearnersNext(), AutoLeave: conf.GetAutoLeave(),
	}
	if err := validateBootstrapPeerAddresses(configuration, state.Peers()); err != nil {
		return err
	}
	actual, err := raftbootstrap.ConfigurationDigest(configuration)
	if err != nil {
		return errors.WithStack(err)
	}
	expected, err := raftbootstrap.ConfigurationDigest(policy.Configuration)
	if err != nil || actual != expected {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return nil
}

func validateBootstrapPeerAddresses(configuration raftbootstrap.Configuration, peers []etcd.Peer) error {
	if len(peers) != len(configuration.Members) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	addresses := make(map[uint64]string, len(peers))
	for _, peer := range peers {
		id := peer.NodeID
		if id == 0 {
			id = etcd.DeriveNodeID(peer.ID)
		}
		if _, exists := addresses[id]; exists {
			return errors.WithStack(raftbootstrap.ErrInconsistent)
		}
		addresses[id] = peer.Address
	}
	for _, member := range configuration.Members {
		if addresses[member.ID] != member.Address {
			return errors.WithStack(raftbootstrap.ErrInconsistent)
		}
	}
	return nil
}

type checkpointValidator = func(kv.BootstrapMetadataReader, kv.PreparedBootstrapActivation, raftbootstrap.PolicyRecord, uint64) error

type checkpointOwner interface {
	BindPreparation(raftbootstrap.Digest, string)
	BindCheckpointPolicyValidator(checkpointValidator)
}

func (spec *GroupBootstrapSpec) bindCheckpoint(sm raftengine.StateMachine, id etcd.WALIdentity, grants *mvccLearnerGrantOwner) error {
	owner, ok := sm.(checkpointOwner)
	if !ok {
		return errors.Wrap(raftbootstrap.ErrInconsistent, "missing protected checkpoint owner")
	}
	owner.BindPreparation(id.PreparationDigest, spec.Dir)
	owner.BindCheckpointPolicyValidator(func(rows kv.BootstrapMetadataReader, prepared kv.PreparedBootstrapActivation, policy raftbootstrap.PolicyRecord, index uint64) error {
		ctx := context.Background()
		cmd, err := kv.ReadSlotPublication(ctx, rows, id.Identity)
		if err != nil {
			return errors.WithStack(err)
		}
		if err := validateImageSourceManifest(prepared, id, cmd.Manifest); err != nil {
			return err
		}
		if policy.Identity != id.Identity || policy.BaselineDigest != id.BaselineDigest {
			return errors.WithStack(raftbootstrap.ErrInconsistent)
		}
		if err := spec.validateCheckpointGeneration(rows, prepared, policy, index, id.NodeID, grants); err != nil {
			return err
		}
		if policy.Generation == 1 {
			return nil
		}
		return validateCurrentCheckpointParticipation(ctx, sm, rows, policy)
	})
	return nil
}

func (spec *GroupBootstrapSpec) validateCheckpointGeneration(rows kv.BootstrapMetadataReader, prepared kv.PreparedBootstrapActivation, policy raftbootstrap.PolicyRecord, index, nodeID uint64, grants *mvccLearnerGrantOwner) error {
	if bootstrapBaselineHasMember(prepared.Probe.Configuration, nodeID) {
		return spec.validatePolicyAtCut(rows, prepared, policy, etcd.SnapshotCut{Index: index})
	}
	if grants == nil {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	enrollment := grants.enrollment.Load()
	if enrollment == nil {
		return errors.Wrap(raftengine.ErrSnapshotDeferred, "waiting for native learner enrollment")
	}
	return spec.validateLearnerGrantPolicy(rows, prepared, policy, etcd.SnapshotCut{Index: index}, enrollment)
}

func validateCurrentCheckpointParticipation(ctx context.Context, sm raftengine.StateMachine, rows kv.BootstrapMetadataReader, policy raftbootstrap.PolicyRecord) error {
	source, ok := sm.(interface {
		MVCCPeerParticipations(context.Context) ([]raftengine.LearnerSnapshotRequest, error)
	})
	if !ok {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	raw, err := readLearnerAddRow(rows, policy.Identity, policy.LastConfigurationIndex)
	if err != nil {
		return err
	}
	var add raftengine.ProtectedLearnerAdd
	if err := json.Unmarshal(raw, &add); err != nil {
		return errors.WithStack(err)
	}
	requests, err := source.MVCCPeerParticipations(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	found := false
	for _, request := range requests {
		if request.Peer == add.Request.Peer {
			if found || request != add.Request {
				return errors.WithStack(raftbootstrap.ErrInconsistent)
			}
			found = true
		}
	}
	if !found {
		return errors.Wrap(raftbootstrap.ErrInconsistent, "missing current learner participation")
	}
	return nil
}
