package raftengine

import (
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
)

type RequiredFeatures = raftbootstrap.RequiredFeatures

// ReadRequiredFeatures reports the persisted protocol requirements for backup export.
func ReadRequiredFeatures(dir string) (RequiredFeatures, error) {
	required, err := raftbootstrap.ReadRequiredFeatures(dir)
	return required, errors.WithStack(err)
}

// EtcdDirectoryMarker describes the fences on an unprotected etcd
// directory. Protected markers always require a matching bootstrap intent
// and must be handled by the protected startup path.
type EtcdDirectoryMarker struct {
	Fenced bool
	RequiredFeatures
}

// ReadDynamoReceiptFence reports the persisted protocol requirement for backup export.
func ReadDynamoReceiptFence(dir string) (bool, error) {
	required, err := raftbootstrap.DynamoReceiptFence(dir)
	return required, errors.WithStack(err)
}

// ParseEtcdDirectoryMarker accepts only canonical on-disk forms. Legacy
// engine names without extensions still use the runtime's name parser.
func ParseEtcdDirectoryMarker(raw string) (EtcdDirectoryMarker, bool) {
	base, required := raftbootstrap.SplitFeatureMarker(raw)
	switch base {
	case "etcd\n", raftbootstrap.MarkerLegacyFenced:
		return EtcdDirectoryMarker{Fenced: base == raftbootstrap.MarkerLegacyFenced, RequiredFeatures: required}, true
	default:
		return EtcdDirectoryMarker{}, false
	}
}

// FencedMarker returns the M1b form without losing a negotiated receipt fence.
func (m EtcdDirectoryMarker) FencedMarker() string {
	return raftbootstrap.WithFeatureMarker(raftbootstrap.MarkerLegacyFenced, m.RequiredFeatures)
}
