package clusterbootstrap

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// A replicated snapshot can contain another member's original preparation row.
// That row is source evidence, never proof of this node's offline migration.
// Before Open, expected is only the desired WAL identity; Open must verify it.
// Before publishing readiness, the caller must separately compare the actual
// RecoveredState identity and VerifyPreparation. Never rewrite J or the WAL.
func ValidateRuntimePreparedBootstrapIdentity(prepared kv.PreparedBootstrapActivation, expected etcd.WALIdentity, activation []byte) error {
	if len(activation) != 0 {
		return validateBootstrapSnapshotSource(prepared, expected, activation)
	}
	if prepared.Manifest != nil {
		return validatePreparedManifest(prepared, expected, *prepared.Manifest)
	}
	// A v1 single-member row contains the complete signed manifest.
	manifest := raftbootstrap.BaselineManifest{BaselineContext: prepared.Probe.BaselineContext,
		Members: []raftbootstrap.BaselineMemberEvidence{prepared.Probe.Evidence}}
	return validatePreparedManifest(prepared, expected, manifest)
}

func validateBootstrapSnapshotSource(prepared kv.PreparedBootstrapActivation, expected etcd.WALIdentity, activation []byte) error {
	command, matched, err := raftbootstrap.ParseActivationCommand(activation)
	if err != nil || !matched {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return validatePreparedManifest(prepared, expected, command.Manifest)
}

func validatePreparedManifest(prepared kv.PreparedBootstrapActivation, expected etcd.WALIdentity, manifest raftbootstrap.BaselineManifest) error {
	if err := raftbootstrap.VerifyBaselineManifest(manifest, prepared.Probe.BaselineContext); err != nil {
		return errors.WithStack(err)
	}
	digest, err := raftbootstrap.BaselineManifestDigest(manifest)
	if err != nil {
		return errors.WithStack(err)
	}
	if digest != prepared.ManifestDigest || digest != expected.PreparationDigest || expected.PreparationDigest == (raftbootstrap.Digest{}) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if err := validateBootstrapSnapshotSourceIdentity(prepared, expected); err != nil {
		return err
	}
	return matchBootstrapSnapshotSourceEvidence(prepared.Probe, manifest)
}

func validateBootstrapSnapshotSourceIdentity(prepared kv.PreparedBootstrapActivation, expected etcd.WALIdentity) error {
	configuration, err := raftbootstrap.ConfigurationDigest(prepared.Probe.Configuration)
	if err != nil {
		return errors.WithStack(err)
	}
	if prepared.Probe.Identity != expected.Identity || configuration != expected.BaselineDigest || !bootstrapBaselineHasMember(prepared.Probe.Configuration, expected.NodeID) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	return nil
}

func matchBootstrapSnapshotSourceEvidence(probe raftbootstrap.BaselineProbe, manifest raftbootstrap.BaselineManifest) error {
	actual, err := raftbootstrap.MarshalBaselineProbe(probe)
	if err != nil {
		return errors.WithStack(err)
	}
	for _, evidence := range manifest.Members {
		if evidence.MemberID != probe.Evidence.MemberID {
			continue
		}
		expected, err := raftbootstrap.MarshalBaselineProbe(raftbootstrap.BaselineProbe{BaselineContext: manifest.BaselineContext, Evidence: evidence})
		if err != nil {
			return errors.WithStack(err)
		}
		if !bytes.Equal(actual, expected) {
			return errors.WithStack(raftbootstrap.ErrInconsistent)
		}
		return nil
	}
	return errors.WithStack(raftbootstrap.ErrInconsistent)
}

func validateStoredPreparation(dir string, metadata kv.BootstrapMetadataReader, prepared kv.PreparedBootstrapActivation, id etcd.WALIdentity, activation []byte) error {
	if prepared.Manifest != nil || len(activation) != 0 || len(prepared.Probe.Configuration.Members) == 1 {
		return ValidateRuntimePreparedBootstrapIdentity(prepared, id, activation)
	}
	manifest, err := kv.ReadActivationManifest(context.Background(), metadata, id.Identity)
	if errors.Is(err, store.ErrKeyNotFound) {
		return validateJournalPreparation(dir, prepared, id)
	}
	if err != nil {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return validatePreparedManifest(prepared, id, manifest)
}

func (spec *GroupBootstrapSpec) validateLocalPreparation(metadata kv.BootstrapMetadataReader, p kv.PreparedBootstrapActivation, id etcd.WALIdentity) error {
	return validateStoredPreparation(spec.Dir, metadata, p, id, spec.Config.Activation)
}

func validateJournalPreparation(dir string, prepared kv.PreparedBootstrapActivation, id etcd.WALIdentity) error {
	if err := ValidatePreparedBootstrapIdentity(prepared, id); err != nil {
		return err
	}
	if err := raftbootstrap.VerifyBaselineProbe(prepared.Probe, prepared.Probe.BaselineContext); err != nil {
		return errors.WithStack(err)
	}
	if prepared.ManifestDigest != id.PreparationDigest || id.PreparationDigest == (raftbootstrap.Digest{}) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if err := etcd.VerifyLocalPreparationJournal(dir, id, prepared.Probe); err != nil {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}
