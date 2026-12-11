package clusterbootstrap

import (
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/kv"
	"github.com/cockroachdb/errors"
)

func BootstrapPayloadValidator(cluster raftbootstrap.UUID) func(raftadmission.Kind, uint64, []byte) error {
	return func(kind raftadmission.Kind, group uint64, payload []byte) error {
		// Legacy/plain wiring has no controller-owned rotation recipe. Keep
		// it closed; protected rotation uses validateBootstrapFinalPayload.
		if kind == raftadmission.Rotation {
			return errors.Join(ErrBootstrapAdmissionPayload, ErrBootstrapRotationRecipe)
		}
		if err := ValidateBootstrapAdmissionPayload(kind, payload); err != nil {
			return err
		}
		return validateBootstrapControlScope(cluster, group, payload)
	}
}

func validateBootstrapControlScope(cluster raftbootstrap.UUID, group uint64, payload []byte) error {
	if matched, err := validateActivationOrLearnerCompletionScope(cluster, group, payload); matched {
		return err
	}
	if expectedGroup, matched, err := kv.MigrationHistoryPayloadScope(payload); matched {
		if err != nil || expectedGroup != group {
			return errors.Join(raftadmission.ErrClosed, err)
		}
		return nil
	}
	if !raftbootstrap.IsReservedControlPayload(payload) {
		return nil
	}
	activation, matched, err := raftbootstrap.ParseActivationCommand(payload)
	if matched {
		if err != nil {
			return errors.WithStack(err)
		}
		return bootstrapWitnessScope(cluster, group, activation.Witness)
	}
	command, matched, err := kv.ParseGuardedBootstrapCommand(payload)
	if err != nil || !matched {
		return errors.Join(raftbootstrap.ErrInvalid, err)
	}
	return bootstrapWitnessScope(cluster, group, command.Witness)
}

func validateActivationOrLearnerCompletionScope(cluster raftbootstrap.UUID, group uint64, payload []byte) (bool, error) {
	if cmd, matched, err := kv.DecodeMVCCActivationCommand(payload); matched {
		if err != nil || cmd.Group != group || cmd.Lineage != cluster {
			return true, errors.Join(raftadmission.ErrClosed, err)
		}
		return true, nil
	}
	if proof, matched, err := kv.DecodeMVCCLearnerCompletion(payload); matched {
		if err != nil || proof.Request.Group != group || proof.Request.Lineage != cluster {
			return true, errors.Join(raftadmission.ErrClosed, err)
		}
		return true, nil
	}
	return false, nil
}

func bootstrapWitnessScope(cluster raftbootstrap.UUID, group uint64, witness raftbootstrap.Witness) error {
	if witness.Cluster != cluster || witness.Group != group {
		return errors.WithStack(raftadmission.ErrClosed)
	}
	return nil
}
