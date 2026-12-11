package clusterbootstrap

import (
	"context"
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
	publicMethods = slices.Clone(publicMethods)
	return func(cfg raftengine.FactoryConfig, transport *etcd.GRPCTransport) (*etcd.BootstrapStartup, error) {
		identity, err := bootstrapRuntimeIdentity(config, files, intent, st, cfg, transport)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		if len(domains) != 1 || domains[0] == nil {
			return nil, errors.New("protected startup requires the process-wide admission arbiter")
		}
		bindCheckpointPreparation(cfg.StateMachine, identity.PreparationDigest, cfg.DataDir)
		domain := domains[0]
		admission := domain.Admission
		owner, err := peersession.NewOwner(peersession.Config{
			Local: config.Local, Provisioned: config.Provisions, Versions: intent.Minimum,
			PublicMethods: publicMethods,
			MethodFactory: func(owner *peersession.Owner) ([]peersession.Method, error) {
				methods := append(etcd.PeerSessionMethodsForOwner(cfg.GroupID, owner), BootstrapSharedGRPCMethods(cfg.GroupID)...)
				methods = append(methods, TTLInlinePeerMethod(cfg.GroupID), slotPeerMethod(cfg.GroupID))
				return append(methods, TimestampAdmissionPeerMethods(cfg.GroupID)...), nil
			},
		})
		if err != nil {
			return nil, errors.WithStack(err)
		}
		options, err := owner.ServerOptions(config.ServerTLS)
		if err != nil {
			owner.Close()
			return nil, errors.WithStack(err)
		}
		nodes := bootstrapSessionNodes(config, cfg.GroupID)
		if err := transport.ConfigurePeerSessions(owner, cfg.GroupID, config.ClientTLS, nodes); err != nil {
			owner.Close()
			return nil, errors.WithStack(err)
		}
		if err := domain.register(cfg.GroupID, owner); err != nil {
			owner.Close()
			return nil, err
		}
		domain.registerActivation(cfg.GroupID, config.Activation)
		var mu sync.Mutex
		spec := &GroupBootstrapSpec{Config: config, Files: files, Intent: intent, Dir: cfg.DataDir, Domain: domain}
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
			PublicReady: func() bool {
				return bootstrapPublicReady(admission, owner, cfg.GroupID)
			},
			AdmissionChanged: func() {
				mu.Lock()
				defer mu.Unlock()
				owner.SuspendGroup(cfg.GroupID)
			},
			RecoveredAdmission: func(state etcd.RecoveredState) error {
				mu.Lock()
				defer mu.Unlock()
				// Any failed re-publication permanently closes this owner rather than
				// retaining an earlier projection's authority.
				if err := installTTLInlineRecoveryProof(context.Background(), cfg.StateMachine, spec, state); err != nil {
					admission.LatchFatal(err)
					owner.Close()
					return err
				}
				if err := publishBootstrapAdmissionRecovery(admission, owner, spec, st, identity, state, domain.encryptionRequest.Configured); err != nil {
					admission.LatchFatal(err)
					owner.Close()
					return err
				}
				return domain.Refresh()
			},
		}, nil
	}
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
	metadata, ok := st.(store.RaftControlMetadataStore)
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
		if err := validatePreparedManifest(prepared, expected, published.Manifest); err != nil {
			return err
		}
	}
	if published.Proof == nil || len(spec.Config.Activation) != 0 {
		if err := spec.validateLocalPreparation(metadata, prepared, expected); err != nil {
			return err
		}
	}
	return spec.validateActivationPolicyGeneration(metadata, prepared, policy, state.AppliedIndex())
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

func loadVerifiedBootstrapPolicy(st store.MVCCStore, expected etcd.WALIdentity, state etcd.RecoveredState) (raftbootstrap.PolicyRecord, error) {
	actual, verified := state.Identity()
	if !verified || actual != expected {
		return raftbootstrap.PolicyRecord{}, errors.WithStack(etcd.ErrWALIdentity)
	}
	policy, err := kv.LoadAppliedBootstrapPolicy(context.Background(), st, expected.Identity, state.AppliedIndex())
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

func bindCheckpointPreparation(sm raftengine.StateMachine, pin raftbootstrap.Digest, dir string) {
	if gate, ok := sm.(interface {
		BindPreparation(raftbootstrap.Digest, string)
	}); ok {
		gate.BindPreparation(pin, dir)
	}
}
