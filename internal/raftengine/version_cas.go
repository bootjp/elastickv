package raftengine

import (
	"bytes"
	"context"
	"errors"
)

var ErrVersionCASUnavailable = errors.New("version CAS admission unavailable")

// VersionCASFrame requires routing evidence from the same Raft log as the CAS.
const VersionCASFrame = "\x06CAS\x03"
const ScopedCASFrame = "\x06CAS\x04"

const versionCASFramePrefix = "\x06CAS"

const MigrationVersionIdentityFrame = "\x06FIXCAS\x01"

// Only known data frames may bypass the reserved encryption opcode range.
func IsFixedCASDataFrame(payload []byte) bool {
	return bytes.Equal(payload, []byte(MigrationVersionIdentityFrame)) ||
		(len(payload) > len(VersionCASFrame) && bytes.HasPrefix(payload, []byte(VersionCASFrame))) ||
		(len(payload) > len(ScopedCASFrame) && bytes.HasPrefix(payload, []byte(ScopedCASFrame)))
}

func IsVersionCASRaftPayload(payload []byte) bool {
	return bytes.HasPrefix(payload, []byte(versionCASFramePrefix))
}

// RequiresVersionCASProof covers both the activation and subsequent CAS.
func RequiresVersionCASProof(payload []byte) bool {
	return IsVersionCASRaftPayload(payload) || bytes.HasPrefix(payload, []byte(MigrationVersionIdentityFrame))
}

type versionCASProofKey struct{}

type VersionCASProof struct {
	Term               uint64
	ConfigurationIndex uint64
	PeerSessions       []<-chan struct{}
}

// PeerSessionsCurrent observes the exact sessions used by this admission.
func (p VersionCASProof) PeerSessionsCurrent() bool {
	for _, done := range p.PeerSessions {
		select {
		case <-done:
			return false
		default:
		}
	}
	return true
}

func WithVersionCASProof(ctx context.Context, proof VersionCASProof) context.Context {
	return context.WithValue(ctx, versionCASProofKey{}, proof)
}

func VersionCASProposalProof(ctx context.Context) (VersionCASProof, bool) {
	proof, ok := ctx.Value(versionCASProofKey{}).(VersionCASProof)
	return proof, ok
}
