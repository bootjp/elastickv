package etcd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func (e *Engine) RouteV4TrustDigest() [32]byte {
	if f, ok := e.fsm.(interface{ RouteV4TrustDigest() [32]byte }); ok && e.nativeAdmission != nil && e.recoveredIdentity != nil {
		return f.RouteV4TrustDigest()
	}
	return [32]byte{}
}

func (e *Engine) ownedNativeProposal(ctx context.Context, data []byte) (proposalRequest, error) {
	// Copy once under the caller's reservation, outside the RawNode loop.
	// Binding and proposal digest cover only the body, not the local ID.
	envelope := encodeProposalEnvelope(0, data)
	payload := envelope[envelopeHeaderSize:]
	digest := sha256.Sum256(payload)
	if e.nativeAdmission != nil {
		bound, err := e.nativeAdmission.BindProposal(ctx, e.groupID, payload)
		if err != nil {
			return proposalRequest{}, errors.WithStack(err)
		}
		if bound == nil {
			return proposalRequest{}, errors.WithStack(raftengine.ErrNativeAdmissionDenied)
		}
		ctx = bound
	}
	id := e.nextID()
	binary.BigEndian.PutUint64(envelope[1:envelopeHeaderSize], id)
	return proposalRequest{ctx: ctx, id: id, envelope: envelope, payload: payload, payloadDigest: digest,
		done: make(chan proposalResult, 1)}, nil
}

// Only the engine loop may call native mutation helpers. Scope callbacks are
// memory-only; persistence, FSM application and owner callbacks stay outside A.
func (e *Engine) nativeState() raftengine.NativeState {
	basic := e.rawNode.BasicStatus()
	return raftengine.NativeState{Term: basic.GetTerm(), Role: translateState(basic.RaftState),
		LeaderID: basic.Lead, ConfigurationIndex: e.nativeConfigurationIndex}
}

func (e *Engine) applyNativeConfChange(change raftpb.ConfChangeI, index uint64) (*raftpb.ConfState, error) {
	var conf *raftpb.ConfState
	err := e.withNative(context.Background(), nil, func() error {
		e.nativeConfigurationCache = nil
		conf = e.rawNode.ApplyConfChange(change)
		e.nativeConfigurationIndex = index
		return nil
	})
	return conf, err
}

func (e *Engine) withNative(ctx context.Context, request *raftengine.NativeRequest, action func() error) error {
	return e.mutateNative(ctx, request, false, action)
}

func (e *Engine) mutateNative(ctx context.Context, request *raftengine.NativeRequest, invalidate bool, action func() error) error {
	if e.nativeAdmission == nil {
		return action()
	}
	var before, after raftengine.NativeState
	attempted := false
	invalidated := false
	err := e.nativeAdmission.WithNative(ctx, e.groupID, func(scope raftengine.NativeScope) error {
		before = e.nativeState()
		scope.Observe(before)
		defer func() {
			after = e.nativeState()
			scope.Observe(after)
		}()
		if request != nil {
			if err := scope.Check(ctx, *request); err != nil {
				return errors.WithStack(err)
			}
		}
		if invalidate {
			scope.Invalidate()
			invalidated = true
		}
		attempted = true
		return action()
	})
	if before != after || invalidated {
		// Observe already closed A's authority; owner cancellation follows only
		// after A and any receipt/owner mutex have been released.
		e.invalidateAdmission()
	}
	if err != nil && !attempted {
		return fmt.Errorf("%w: %w", raftengine.ErrNativeAdmissionDenied, err)
	}
	return errors.WithStack(err)
}

func validateNativeAdmissionConfig(cfg OpenConfig) error {
	if cfg.NativeIdentity == nil && cfg.RecoveredAdmission == nil && cfg.AdmissionChanged == nil && cfg.BeforeAdmissionChange == nil {
		return nil
	}
	if cfg.NativeIdentity == nil {
		return errors.WithStack(ErrWALIdentity)
	}
	if cfg.NativeAdmission == nil || cfg.GroupID != cfg.NativeIdentity.Identity.Group {
		return errors.New("protected native engine requires admission and matching group identity")
	}
	return nil
}

func (e *Engine) invalidateNativeAdmission() {
	if e.nativeAdmission == nil {
		return
	}
	// Cancellation must not prevent fail-closed invalidation.
	_ = e.nativeAdmission.WithNative(context.Background(), e.groupID, func(scope raftengine.NativeScope) error {
		scope.Invalidate()
		return nil
	})
}

func (e *Engine) validateNativeResult(ctx context.Context) error {
	if e.nativeAdmission == nil {
		return nil
	}
	if err := e.nativeAdmission.ValidateResult(ctx); err != nil {
		// Submission may already be durable. Preserve the existing ambiguous
		// outcome sentinel, never turn invalidation into a definitive rejection.
		return errors.Wrapf(raftengine.ErrLeadershipLost, "native result admission expired: %v", err)
	}
	return nil
}

func (e *Engine) nativeProposalResult(ctx context.Context, result proposalResult) (*raftengine.ProposalResult, error) {
	if result.err != nil {
		return nil, result.err
	}
	if err := e.validateNativeResult(ctx); err != nil {
		return nil, err
	}
	return result.result, nil
}

// checkVersionCASProposal runs on the RawNode owner immediately before append.
// Protected payload inspection also requires a proof when the frame is encrypted.
func (e *Engine) checkVersionCASProposal(req proposalRequest, preflight uint64) error {
	if preflight != 0 {
		return e.recheckRouteProposal(req, preflight)
	}
	plain, err := e.plaintextMigrationProposal(req.payload)
	if err != nil {
		return err
	}
	if bytes.HasPrefix(plain, []byte(raftengine.RouteScopedMigrationFrame)) {
		return raftengine.ErrVersionCASUnavailable
	}
	if err := checkDisabledMigrationProposal(plain); err != nil {
		return err
	}
	proof, ok := raftengine.VersionCASProposalProof(req.ctx)
	if !ok {
		if raftengine.RequiresVersionCASProof(plain) {
			return raftengine.ErrVersionCASUnavailable
		}
		return nil
	}
	if !e.validVersionCASProof(proof) {
		return raftengine.ErrVersionCASUnavailable
	}
	return nil
}

// The owner retains the immutable proposal through append. Do not take
// applyMu under WithNative or the payload fence: revocation shares those locks.
func (e *Engine) preflightRouteProposal(req proposalRequest) (uint64, error) {
	if _, ok := raftengine.VersionCASProposalProof(req.ctx); !ok || !raftengine.RoutePreflightRequested(req.ctx) {
		return 0, nil
	}
	plain, err := e.plaintextMigrationProposal(req.payload)
	if err != nil || !bytes.HasPrefix(plain, []byte(raftengine.RouteScopedMigrationFrame)) {
		return 0, err
	}
	if err := e.checkRouteActivationProposal(req, plain); err != nil {
		return 0, err
	}
	return e.applied, nil
}

func (e *Engine) recheckRouteProposal(req proposalRequest, applied uint64) error {
	proof, ok := raftengine.VersionCASProposalProof(req.ctx)
	if !ok || !e.validVersionCASProof(proof) || e.applied != applied || !e.routeActivationIdle() {
		return raftengine.ErrVersionCASUnavailable
	}
	return errors.WithStack(req.ctx.Err())
}

func (e *Engine) checkRouteActivationProposal(req proposalRequest, plain []byte) error {
	proof, ok := raftengine.VersionCASProposalProof(req.ctx)
	if !ok || e.nativeAdmission == nil || e.recoveredIdentity == nil || !e.validVersionCASProof(proof) {
		return raftengine.ErrVersionCASUnavailable
	}
	if !e.routeActivationIdle() {
		return raftengine.ErrVersionCASUnavailable
	}
	if !e.routeActivationEnvelopeMatches(plain, req.payload) {
		return raftengine.ErrVersionCASUnavailable
	}
	probe, ok := e.fsm.(interface {
		PreflightRouteActivation(context.Context, raftengine.NativeConfiguration, uint64, uint64, []byte) error
	})
	conf := e.captureApplyNativeConfiguration()
	if !ok || conf == nil {
		return raftengine.ErrVersionCASUnavailable
	}
	if err := probe.PreflightRouteActivation(req.ctx, *conf, e.applied, proof.Term, plain); err != nil {
		return errors.Join(raftengine.ErrVersionCASUnavailable, err)
	}
	return nil
}

// Before cutover, apply consumes the original bytes even when admission
// could decode an envelope. Never validate one frame and append another.
func (e *Engine) routeActivationEnvelopeMatches(plain, payload []byte) bool {
	return bytes.Equal(plain, payload) || (e.raftCutoverIndex != nil && e.raftCutoverIndex() != inertRaftCutoverIndex())
}

func (e *Engine) routeActivationIdle() bool {
	if e.snapshotTransition.Load() || e.rawNode.HasReady() || e.rawNode.BasicStatus().GetCommit() != e.applied {
		return false
	}
	if p := e.storagePipeline; p != nil && (p.diskIssued != p.diskRetired || p.diskOutstanding != 0 || p.applyOutstanding != 0 || len(p.applyDeferred) != 0) {
		return false
	}
	last, err := e.storage.LastIndex()
	return err == nil && last == e.applied
}

func (e *Engine) validVersionCASProof(proof raftengine.VersionCASProof) bool {
	return proof.Term != 0 && proof.ConfigurationIndex != 0 &&
		proof.Term == e.rawNode.BasicStatus().GetTerm() &&
		proof.ConfigurationIndex == e.currentConfigIndex() &&
		proof.ConfigurationIndex == e.nativeConfigurationIndex && !e.hasPendingConfChange()
}

func checkDisabledMigrationProposal(plain []byte) error {
	if bytes.HasPrefix(plain, []byte("\x06MVI")) {
		switch string(plain) {
		case raftengine.LegacyMigrationVersionIdentityFrame, raftengine.RetirementMigrationVersionIdentityFrame, raftengine.MigrationVersionIdentityFrame:
			return nil
		}
		return raftengine.ErrVersionCASUnavailable
	}
	if disabledVersionCleanupFrame(plain) {
		return raftbootstrap.ErrMigrationCleanupCutover
	}
	return nil
}

func disabledVersionCleanupFrame(plain []byte) bool {
	if len(plain) == 0 {
		return false
	}
	switch plain[0] {
	case raftengine.RetireV4SourceBracketOpcode, raftengine.MigrationPromoteFrameOpcode, raftengine.MVCCPromotionFrameOpcode:
		return true
	}
	if plain[0] == raftengine.MVCCHistoryFrameOpcode {
		var op struct{ Cleanup *json.RawMessage }
		return json.Unmarshal(plain[1:], &op) != nil || op.Cleanup != nil
	}
	if plain[0] != raftengine.MigrationCleanupFrameOpcode {
		return false
	}
	req := &pb.CleanupMigrationRequest{}
	if err := proto.Unmarshal(plain[1:], req); err != nil {
		return true
	}
	// Current non-version controls occupy [2,8]. Unknown future modes
	// remain closed until admission is updated for their semantics.
	return req.GetMode() < pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_METADATA ||
		req.GetMode() > pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_NAMESPACE_ADMISSION
}

// Once cutover is active every new proposal must decrypt before admission.
// Before cutover, reject malformed envelope-shaped proposals as well: a
// preceding committed cutover could make them executable at apply time.
func (e *Engine) plaintextMigrationProposal(payload []byte) ([]byte, error) {
	if e.raftCutoverIndex != nil && e.raftCutoverIndex() != inertRaftCutoverIndex() {
		if e.raftCipher == nil {
			return nil, errors.Wrap(raftengine.ErrNativeAdmissionDenied, "raft proposal requires an envelope cipher")
		}
		plain, err := encryption.UnwrapRaftPayload(e.raftCipher, payload)
		return plain, errors.Wrap(err, "native proposal raft envelope unwrap")
	}
	if e.raftCipher == nil || len(payload) < encryption.EnvelopeOverhead ||
		payload[0] != encryption.EnvelopeVersionV1 || payload[1] != 0 {
		return payload, nil
	}
	plain, err := encryption.UnwrapRaftPayload(e.raftCipher, payload)
	return plain, errors.Wrap(err, "native proposal raft envelope unwrap")
}
