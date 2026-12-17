package store

import (
	"bytes"
	"crypto/sha256"

	"github.com/cockroachdb/errors"
)

const RouteScopedVersion byte = 4

// RouteActivationRecord replaces the one-byte migration marker. Keep the
// complete predecessor identity: a restored logical cut with the same index
// but another term or entry digest must not inherit this activation.
type RouteActivationRecord struct {
	Entry            MVCCActivation
	Logical          MVCCActivation
	Attempt          [32]byte
	DedicatedData    bool
	DedicatedControl bool
}

func RouteScopedMigrationManifest() [32]byte {
	return sha256.Sum256([]byte("elastickv/migration/v4/apply,physical-v1,physical-v2,route-selectors,history-holds,scoped-absence-events,local-adoption,snapshot,dedicated-data-v1,dedicated-control-v1,stream-v11"))
}

func DataOnlyRouteScopedMigrationManifest() [32]byte {
	return sha256.Sum256([]byte("elastickv/migration/v4/apply,physical-v1,physical-v2,route-selectors,history-holds,scoped-absence-events,local-adoption,snapshot,dedicated-data-v1,stream-v10"))
}

// LegacyRouteScopedMigrationManifest remains valid for replay. Its groups
// cannot emit the new on-disk layout, even with certified capacity.
func LegacyRouteScopedMigrationManifest() [32]byte {
	return sha256.Sum256([]byte("elastickv/migration/v4/apply,physical-v1,physical-v2,route-selectors,history-holds,scoped-absence-events,local-adoption,snapshot"))
}

func (r RouteActivationRecord) valid() bool {
	return (!r.DedicatedControl || r.DedicatedData) && r.validProvenance()
}

func (r RouteActivationRecord) validProvenance() bool {
	return r.Entry.valid() && r.Logical.valid() && r.Entry.Group != 0 &&
		r.Entry.Group == r.Logical.Group && r.Entry.Lineage == r.Logical.Lineage &&
		r.Entry.Index > r.Logical.Index && r.Entry.Term >= r.Logical.Term &&
		r.Entry.ConfigurationIndex >= r.Logical.ConfigurationIndex && r.Attempt != [32]byte{}
}

func (r RouteActivationRecord) MarshalBinary() ([]byte, error) {
	if !r.valid() {
		return nil, errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "invalid route activation provenance")
	}
	body := append([]byte{RouteScopedVersion}, r.Entry.encode()...)
	body = append(body, r.Logical.encode()...)
	body = append(body, r.Attempt[:]...)
	manifest := LegacyRouteScopedMigrationManifest()
	switch {
	case r.DedicatedControl:
		manifest = RouteScopedMigrationManifest()
	case r.DedicatedData:
		manifest = DataOnlyRouteScopedMigrationManifest()
	}
	body = append(body, manifest[:]...)
	digest := sha256.Sum256(body)
	return append(body, digest[:]...), nil
}

func DecodeRouteActivationRecord(data []byte) (RouteActivationRecord, error) {
	const end = 1 + 2*mvccActivationSize
	if len(data) != end+3*sha256.Size || data[0] != RouteScopedVersion {
		return RouteActivationRecord{}, errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "invalid route activation envelope")
	}
	entry, err := decodeMVCCActivation(data[1 : 1+mvccActivationSize])
	if err != nil {
		return RouteActivationRecord{}, err
	}
	logical, err := decodeMVCCActivation(data[1+mvccActivationSize : end])
	if err != nil {
		return RouteActivationRecord{}, err
	}
	r := RouteActivationRecord{Entry: entry, Logical: logical, Attempt: [32]byte(data[end : end+sha256.Size])}
	manifest := [32]byte(data[end+sha256.Size : end+2*sha256.Size])
	r.DedicatedControl = manifest == RouteScopedMigrationManifest()
	r.DedicatedData = r.DedicatedControl || manifest == DataOnlyRouteScopedMigrationManifest()
	canonical, err := r.MarshalBinary()
	if err != nil || !bytes.Equal(canonical, data) {
		return RouteActivationRecord{}, errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "invalid route activation manifest or checksum")
	}
	return r, nil
}

func (r RouteActivationRecord) covers(d MigrationDrainInventory) bool {
	return d.Group == r.Logical.Group && d.Lineage == r.Logical.Lineage &&
		d.Index > r.Logical.Index && d.Index == r.Entry.Index-1
}

func (r RouteActivationRecord) VerifyCut(logical MVCCActivation, inventory MigrationDrainInventory, applied uint64) error {
	if !r.valid() || r.Logical != logical || r.Entry.Index > applied || !r.covers(inventory) {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "inconsistent route activation cut")
	}
	if err := inventory.checkTerminal(); err != nil {
		return err
	}
	attempt, err := inventory.ActivationAttempt()
	if err != nil {
		return err
	}
	if attempt != r.Attempt {
		return errors.Wrap(ErrMigrationDrainEvidenceUnavailable, "route activation inventory changed")
	}
	return nil
}
