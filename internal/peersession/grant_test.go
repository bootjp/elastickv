package peersession

import (
	"bytes"
	"context"
	"crypto/sha256"
	"sync/atomic"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession/wire"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const grantTokenHeader = "x-test-grant-startup"
const grantToken = "test startup token"
const requestBytes = "test epoch declaration"
const grantBytes = "test signed grant and applied-add record"

var testGrantClaims = GrantClaims{LeaderTerm: 7, Barrier: 19, AppliedAdd: raftbootstrap.Digest{3}}

type testGrantRuntime struct{ revoked atomic.Bool }

func (*testGrantRuntime) AuthenticateGrant(ctx context.Context, _ Binding) error {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get(grantTokenHeader)
	if len(values) != 1 || values[0] != grantToken {
		return ErrDenied
	}
	return nil
}

func (*testGrantRuntime) RequestGrant(_ context.Context, a GrantAttempt) ([]byte, error) {
	if a.Candidate != a.Local || a.Challenge == (Nonce{}) {
		return nil, ErrDenied
	}
	return []byte(requestBytes), nil
}

func (*testGrantRuntime) IssueGrant(_ context.Context, a GrantAttempt, nonce Nonce, request []byte) ([]byte, GrantClaims, error) {
	if a.Leader != a.Local || a.Challenge == (Nonce{}) || nonce == (Nonce{}) || !bytes.Equal(request, []byte(requestBytes)) {
		return nil, GrantClaims{}, ErrDenied
	}
	return []byte(grantBytes), testGrantClaims, nil
}

func (*testGrantRuntime) AcceptGrant(_ context.Context, a GrantAttempt, nonce Nonce, request, grant []byte) (GrantClaims, error) {
	if a.Candidate != a.Local || a.Challenge == (Nonce{}) || nonce == (Nonce{}) ||
		!bytes.Equal(request, []byte(requestBytes)) || !bytes.Equal(grant, []byte(grantBytes)) {
		return GrantClaims{}, ErrDenied
	}
	return testGrantClaims, nil
}

func (a *testGrantRuntime) RecheckGrant(_ context.Context, grant OwnedGrant) error {
	if a.revoked.Load() || grant.Digest != sha256.Sum256([]byte(grantBytes)) || grant.Claims != testGrantClaims || grant.Session == (raftbootstrap.Digest{}) {
		return ErrDenied
	}
	return nil
}

func TestNativeGrantEnablesOnlyCatchupOnItsPhysicalConnection(t *testing.T) {
	t.Parallel()
	for _, leaderDials := range []bool{false, true} {
		name := "candidate dials"
		if leaderDials {
			name = "leader dials"
		}
		t.Run(name, func(t *testing.T) {
			opts := fixtureOptions{clientState: Prejoin, learner: true, inMemory: true, beforeApply: true, grants: &testGrantRuntime{}}
			if leaderDials {
				opts.clientState, opts.serverLearner = Intact, true
			}
			f := setupNative(t, opts)
			cc, other := f.dial(t), f.dial(t)
			h, otherHandle := f.handshake(t, cc), f.handshake(t, other)
			ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
			defer cancel()
			ctx = metadata.AppendToOutgoingContext(ctx, grantTokenHeader, grantToken)
			leader := f.serverNode
			if leaderDials {
				leader = f.clientNode
			}
			var reply wire.Frame
			require.Error(t, h.Invoke(ctx, cc, sendMethod, request(Catchup), &reply))
			require.NoError(t, h.AuthorizeLearnerCatchup(ctx, cc, leader))
			require.NoError(t, h.Invoke(ctx, cc, sendMethod, request(Catchup), &reply))
			require.Error(t, h.AuthorizeLearnerCatchup(ctx, cc, leader), "the same session cannot renew")
			require.NoError(t, h.Invoke(ctx, cc, sendMethod, request(Catchup), &reply))
			for _, lane := range []Traffic{Replication, Vote, Control, Data, Registration, PolicyControl, LearnerCompletion} {
				require.Error(t, h.Invoke(ctx, cc, sendMethod, request(lane), &reply), "lane %v", lane)
			}
			require.Error(t, h.Invoke(ctx, other, sendMethod, request(Catchup), &reply))
			require.Error(t, otherHandle.Invoke(ctx, other, sendMethod, request(Catchup), &reply))
		})
	}
}

func TestRemoteLearnerGrantRequiresTrustedRoles(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		state      raftbootstrap.ConfState
		extraVoter bool
	}{
		{
			name: "remote issuer is a learner", extraVoter: true,
			state: raftbootstrap.ConfState{Voters: []uint64{3}, Learners: []uint64{1, 2}},
		},
		{name: "local candidate is a voter", state: raftbootstrap.ConfState{Voters: []uint64{1, 2}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setupNative(t, fixtureOptions{clientState: Prejoin, learner: true, inMemory: true, grants: &testGrantRuntime{}})
			view, ok := f.client.GroupProjection(testGroup)
			require.True(t, ok)
			view.Generation++
			view.Configuration.State = tc.state
			if tc.extraVoter {
				view.Configuration.Members = append(view.Configuration.Members, raftbootstrap.Member{
					ID: 3, Address: "voter.test:9002", PublicKeyDigest: raftbootstrap.Digest{3},
				})
			}
			require.NoError(t, f.client.UpdateGroup(view))

			h := f.handshake(t, f.dial(t))
			_, err := h.grantAttempt(f.serverNode.Member)
			require.ErrorIs(t, err, ErrDenied)
		})
	}
}

func TestNativeGrantRequiresStartupCredentialsAndExactAck(t *testing.T) {
	t.Parallel()
	for _, corruptAck := range []bool{false, true} {
		options := fixtureOptions{clientState: Prejoin, learner: true, inMemory: true, grants: &testGrantRuntime{}}
		if corruptAck {
			options.wrap = func(o *Owner) wire.PeerSessionServer { return wrongAckServer{o} }
		}
		f := setupNative(t, options)
		cc := f.dial(t)
		h := f.handshake(t, cc)
		ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
		opts := []grpc.CallOption{}
		if corruptAck {
			opts = append(opts, grpc.PerRPCCredentials(grantStartupCredentials{}))
		}
		require.Error(t, h.AuthorizeLearnerCatchup(ctx, cc, f.serverNode, opts...))
		cancel()
		select {
		case <-h.Done():
		default:
			t.Fatal("failed exchange left its connection open")
		}
		var reply wire.Frame
		require.Error(t, h.Invoke(t.Context(), cc, sendMethod, request(Catchup), &reply))
		require.Zero(t, f.service.delivered.Load())
	}
}

// Change only the digest acknowledged by the candidate. The leader must refuse
// to confirm the offer even though its signed bytes passed candidate validation.
type wrongAckServer struct{ *Owner }

func (s wrongAckServer) AuthorizeLearnerCatchup(stream wire.PeerSession_AuthorizeLearnerCatchupServer) error {
	return s.Owner.AuthorizeLearnerCatchup(wrongAckStream{stream})
}

type wrongAckStream struct {
	wire.PeerSession_AuthorizeLearnerCatchupServer
}

func (s wrongAckStream) RecvMsg(v any) error {
	if err := s.PeerSession_AuthorizeLearnerCatchupServer.RecvMsg(v); err != nil {
		return err
	}
	frame, ok := v.(*wire.Frame)
	if ok && len(frame.Body) > len(magic)+1 && frame.Body[len(magic)] == grantAckKind {
		frame.Body[len(frame.Body)-1] ^= 1
	}
	return nil
}

type grantStartupCredentials struct{}

func (grantStartupCredentials) RequireTransportSecurity() bool { return true }
func (grantStartupCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{grantTokenHeader: grantToken}, nil
}

func TestNativeGrantReceiptAdmissionAndRevocation(t *testing.T) {
	t.Parallel()
	runtime := &testGrantRuntime{}
	f := setupNative(t, fixtureOptions{clientState: Prejoin, learner: true, inMemory: true, grants: runtime, capture: true})
	cc := f.dial(t)
	h := f.handshake(t, cc)
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	require.NoError(t, h.AuthorizeLearnerCatchup(ctx, cc, f.serverNode, grpc.PerRPCCredentials(grantStartupCredentials{})))
	var reply wire.Frame
	require.NoError(t, h.Invoke(ctx, cc, sendMethod, request(Catchup), &reply))
	receipt := <-f.service.received
	require.Equal(t, f.group.Generation, receipt.LocalGeneration())
	require.NoError(t, receipt.Check(ctx))
	admitted := false
	require.NoError(t, receipt.WithAdmission(ctx, func() error { admitted = true; return nil }))
	require.True(t, admitted)

	// Publish a new generation while the transport close is still deferred.
	next := f.group
	next.Generation++
	closeTransport, err := f.server.UpdateGroupProjection(next)
	require.NoError(t, err)
	defer closeTransport()
	require.Error(t, receipt.WithAdmission(ctx, func() error { t.Error("revoked receipt admitted"); return nil }))
	require.Error(t, receipt.Check(ctx))
	closeTransport()
	select {
	case <-h.Done():
	case <-ctx.Done():
		t.Fatal("group revocation did not close the physical connection")
	}
}

func TestNativeGrantLiveRecheckClosesStream(t *testing.T) {
	t.Parallel()
	runtime := &testGrantRuntime{}
	f := setupNative(t, fixtureOptions{clientState: Prejoin, learner: true, inMemory: true, grants: runtime})
	cc := f.dial(t)
	h := f.handshake(t, cc)
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	require.NoError(t, h.AuthorizeLearnerCatchup(ctx, cc, f.serverNode, grpc.PerRPCCredentials(grantStartupCredentials{})))
	s, err := h.NewStream(ctx, cc, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, streamMethod)
	require.NoError(t, err)
	require.NoError(t, s.SendMsg(request(Catchup)))
	var reply wire.Frame
	require.NoError(t, s.RecvMsg(&reply))
	runtime.revoked.Store(true)
	require.Error(t, s.SendMsg(request(Catchup)))
	select {
	case <-f.service.ended:
	case <-ctx.Done():
		t.Fatal("grant revocation left the stream open")
	}
	require.Error(t, s.RecvMsg(&reply))
}

func TestNativeLegacyCatchupReceiptCannotAdmit(t *testing.T) {
	t.Parallel()
	legacy := &testCatchupAuthorizer{pending: PendingClear, phase: GrantReciprocallyAcknowledged}
	f := setupNative(t, fixtureOptions{clientState: Prejoin, learner: true, inMemory: true, authorizer: legacy, capture: true})
	cc := f.dial(t)
	h := f.handshake(t, cc)
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	var reply wire.Frame
	require.NoError(t, h.Invoke(ctx, cc, sendMethod, request(Catchup), &reply))
	receipt := <-f.service.received
	require.NoError(t, receipt.Check(ctx))
	require.Error(t, receipt.WithAdmission(ctx, func() error { t.Error("legacy receipt admitted"); return nil }))
}

type pausingGrantRuntime struct {
	testGrantRuntime
	accepting chan struct{}
	resume    chan struct{}
}

func (a *pausingGrantRuntime) AcceptGrant(ctx context.Context, attempt GrantAttempt, nonce Nonce, request, grant []byte) (GrantClaims, error) {
	close(a.accepting)
	select {
	case <-a.resume:
		return a.testGrantRuntime.AcceptGrant(ctx, attempt, nonce, request, grant)
	case <-ctx.Done():
		return GrantClaims{}, ctx.Err()
	}
}

func TestNativeGrantRevocationDuringExchange(t *testing.T) {
	t.Parallel()
	runtime := &pausingGrantRuntime{accepting: make(chan struct{}), resume: make(chan struct{})}
	f := setupNative(t, fixtureOptions{clientState: Prejoin, learner: true, inMemory: true, grants: runtime})
	cc := f.dial(t)
	h := f.handshake(t, cc)
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		finished <- h.AuthorizeLearnerCatchup(ctx, cc, f.serverNode, grpc.PerRPCCredentials(grantStartupCredentials{}))
	}()
	select {
	case <-runtime.accepting:
	case <-ctx.Done():
		t.Fatal("candidate did not receive the grant offer")
	}
	var reply wire.Frame
	require.Error(t, h.Invoke(ctx, cc, sendMethod, request(Catchup), &reply))
	f.server.RevokeGroup(testGroup)
	close(runtime.resume)
	select {
	case err := <-finished:
		require.Error(t, err)
	case <-ctx.Done():
		t.Fatal("grant exchange did not end after revocation")
	}
	require.Error(t, h.Invoke(ctx, cc, sendMethod, request(Catchup), &reply))
	require.Zero(t, f.service.delivered.Load())
}
