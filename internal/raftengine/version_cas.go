package raftengine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
)

var ErrVersionCASUnavailable = errors.New("version CAS admission unavailable")

// VersionCASFrame requires routing evidence from the same Raft log as the CAS.
const VersionCASFrame = "\x06CAS\x02"

const versionCASFramePrefix = "\x06CAS"

const MigrationVersionIdentityFrame = "\x06MVI\x03"

const RetirementMigrationVersionIdentityFrame = "\x06MVI\x02"

const LegacyMigrationVersionIdentityFrame = "\x06MVI\x01"

func IsVersionCASRaftPayload(payload []byte) bool {
	return bytes.HasPrefix(payload, []byte(versionCASFramePrefix))
}

// RequiresVersionCASProof covers both the activation and subsequent CAS.
func RequiresVersionCASProof(payload []byte) bool {
	if len(payload) > 0 && payload[0] == MVCCHistoryFrameOpcode {
		var command struct {
			Hold *struct{ V4Activation json.RawMessage }
		}
		return json.Unmarshal(payload[1:], &command) != nil || (command.Hold != nil && command.Hold.V4Activation != nil)
	}
	return IsVersionCASRaftPayload(payload) || bytes.HasPrefix(payload, []byte("\x06MVI"))
}

type versionCASProofKey struct{}

type routePreflightKey struct{}

// WithRoutePreflight requests a dry run before native admission. This is
// only a scheduling hint: append rejects V4 frames without a successful probe.
func WithRoutePreflight(ctx context.Context) context.Context {
	return context.WithValue(ctx, routePreflightKey{}, true)
}

func RoutePreflightRequested(ctx context.Context) bool {
	return ctx.Value(routePreflightKey{}) == true
}

type VersionCASProof struct {
	Term               uint64
	ConfigurationIndex uint64
}

func WithVersionCASProof(ctx context.Context, proof VersionCASProof) context.Context {
	return context.WithValue(ctx, versionCASProofKey{}, proof)
}

func VersionCASProposalProof(ctx context.Context) (VersionCASProof, bool) {
	proof, ok := ctx.Value(versionCASProofKey{}).(VersionCASProof)
	return proof, ok
}
