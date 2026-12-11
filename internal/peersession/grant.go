package peersession

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"slices"
	"time"

	"github.com/bootjp/elastickv/internal/peersession/wire"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
)

const grantMethod = wire.PeerSession_AuthorizeLearnerCatchup_FullMethodName

// Bound the lifetime of a single attempt, including its runtime callbacks.
const grantExchangeTimeout = 30 * time.Second

// After the client selects the leader, the candidate sends the request, the
// leader offers G and D, the candidate acknowledges their digest, and the
// leader confirms it after a live recheck. Both sides wait for clean stream
// completion in the receive direction before installing the local grant.
const (
	grantHelloKind = ackKind + 1 + iota
	grantRequestKind
	grantOfferKind
	grantAckKind
	grantConfirmKind
)

// AuthorizeLearnerCatchup runs a single exchange on an already handshaken
// client handle. Either the candidate or the leader can dial. Pass the expected
// leader endpoint and any startup credentials in opts or outgoing metadata.
// A failed exchange consumes the attempt and closes its physical connection.
func (h *Handle) AuthorizeLearnerCatchup(ctx context.Context, cc grpc.ClientConnInterface, leader Node, opts ...grpc.CallOption) (err error) {
	if !h.owned() || !h.c.client || h.owner.grants == nil {
		return ErrDenied
	}
	attempt, err := h.grantAttempt(leader.Member)
	if err != nil || attempt.Leader != leader {
		return ErrDenied
	}
	if err := h.beginGrant(); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			h.Close()
		}
	}()
	ctx, cancel := boundContext(ctx, h.s.ctx)
	defer cancel()
	ctx, timeout := context.WithTimeout(ctx, grantExchangeTimeout)
	defer timeout()
	return h.exchangeClientGrant(ctx, cc, attempt, opts)
}

func (h *Handle) exchangeClientGrant(ctx context.Context, cc grpc.ClientConnInterface, attempt GrantAttempt, opts []grpc.CallOption) error {
	options, err := h.options(opts, func(ctx context.Context) error { return errors.WithStack(ctx.Err()) })
	if err != nil {
		return err
	}
	options = append(options, grpc.ForceCodec(StrictCodec{}), grpc.MaxCallRecvMsgSize(MaxControlMessageSize), grpc.MaxCallSendMsgSize(MaxControlMessageSize))
	stream, err := wire.NewPeerSessionClient(cc).AuthorizeLearnerCatchup(ctx, options...)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := sendGrantFrame(stream, grantHelloKind, binary.BigEndian.AppendUint64(nil, attempt.Leader.Member)); err != nil {
		return err
	}
	grant, err := h.runGrantExchange(ctx, stream, attempt)
	if err != nil {
		return err
	}
	if err := stream.CloseSend(); err != nil {
		return errors.WithStack(err)
	}
	return h.finishGrant(ctx, stream, grant)
}

func (o *Owner) AuthorizeLearnerCatchup(stream wire.PeerSession_AuthorizeLearnerCatchupServer) error {
	if o.grants == nil {
		return denied()
	}
	h, err := o.incoming(stream.Context(), grantMethod)
	if err != nil {
		return err
	}
	ctx, cancel := boundContext(stream.Context(), h.s.ctx)
	defer cancel()
	ctx, timeout := context.WithTimeout(ctx, grantExchangeTimeout)
	defer timeout()
	if o.grants.AuthenticateGrant(ctx, h.s.binding) != nil || ctx.Err() != nil || h.beginGrant() != nil {
		return denied()
	}
	// Closing the native transport also unblocks RecvMsg if the peer stalls.
	stop := context.AfterFunc(ctx, h.Close)
	defer stop()
	if err := h.exchangeServerGrant(ctx, stream); err != nil {
		h.Close()
		return denied()
	}
	return nil
}

func (h *Handle) exchangeServerGrant(ctx context.Context, stream grantStream) error {
	hello, err := recvGrantFrame(stream, grantHelloKind)
	if err != nil || len(hello) != binary.Size(uint64(0)) {
		return ErrDenied
	}
	attempt, err := h.grantAttempt(binary.BigEndian.Uint64(hello))
	if err != nil {
		return err
	}
	grant, err := h.runGrantExchange(ctx, stream, attempt)
	if err != nil {
		return err
	}
	return h.finishGrant(ctx, stream, grant)
}

func (h *Handle) beginGrant() error {
	o := h.owner
	o.mu.Lock()
	defer o.mu.Unlock()
	if !h.grantSessionLocked() || h.s.grantAttempted {
		return ErrDenied
	}
	h.s.grantAttempted = true
	return nil
}

func (h *Handle) grantSessionLocked() bool {
	o := h.owner
	s := h.s
	g := o.groups[s.binding.Group]
	return o.currentLocked(h.c, s) && s.phase == complete && g.Pending == PendingClear &&
		g.Stage >= IdentityReady && s.local.MarkerReady && s.remote.MarkerReady &&
		s.local.State != Lost && s.remote.State != Lost
}

func (h *Handle) grantAttempt(id uint64) (GrantAttempt, error) {
	b := h.s.binding
	a := GrantAttempt{Binding: b, Leader: b.Local, Candidate: b.Remote}
	if id == b.Remote.Member {
		a.Leader, a.Candidate = b.Remote, b.Local
	}
	h.owner.mu.Lock()
	defer h.owner.mu.Unlock()
	if id != a.Leader.Member || !h.grantAllowedLocked(a) {
		return GrantAttempt{}, ErrDenied
	}
	return a, nil
}

func (h *Handle) grantAllowedLocked(a GrantAttempt) bool {
	if !h.grantSessionLocked() {
		return false
	}
	s := h.s
	g := h.owner.groups[a.Group]
	if !voter(a.Leader, g) {
		return false
	}
	if a.Leader == a.Local {
		return s.local.State == Intact && g.Floor.ActivationIndex != 0 && learner(a.Candidate, g)
	}
	return s.remote.State == Intact && s.remote.Floor.ActivationIndex != 0 && remoteGrantCandidate(a, g)
}

func remoteGrantCandidate(a GrantAttempt, g Group) bool {
	if a.Candidate != a.Local {
		return false
	}
	if learner(a.Candidate, g) {
		return true
	}
	// The initial learner may be absent from the trusted baseline. Its grant
	// authorizer must bind the request to its independently recovered enrollment.
	return g.State == Prejoin && !slices.ContainsFunc(g.Configuration.Members, func(member raftbootstrap.Member) bool {
		return member.ID == a.Candidate.Member
	})
}

type grantStream interface {
	SendMsg(any) error
	RecvMsg(any) error
}

func (h *Handle) runGrantExchange(ctx context.Context, stream grantStream, a GrantAttempt) (OwnedGrant, error) {
	if a.Local == a.Leader {
		return h.issueGrant(ctx, stream, a)
	}
	return h.acceptGrant(ctx, stream, a)
}

func (h *Handle) issueGrant(ctx context.Context, stream grantStream, a GrantAttempt) (OwnedGrant, error) {
	challenge, request, err := recvGrantBlob(stream, grantRequestKind)
	if err != nil {
		return OwnedGrant{}, err
	}
	a.Challenge = challenge
	var nonce Nonce
	if _, err := rand.Read(nonce[:]); err != nil {
		return OwnedGrant{}, errors.WithStack(err)
	}
	record, claims, err := h.owner.grants.IssueGrant(ctx, a, nonce, request)
	if err != nil || !validGrantBlob(record) {
		return OwnedGrant{}, ErrDenied
	}
	record = bytes.Clone(record)
	grant := makeOwnedGrant(a, nonce, claims, record)
	if err := h.recheckOwnedGrant(ctx, grant); err != nil {
		return OwnedGrant{}, err
	}
	if err := sendGrantFrame(stream, grantOfferKind, nonce[:], record); err != nil {
		return OwnedGrant{}, err
	}
	if err := recvGrantDigest(stream, grantAckKind, grant.Digest); err != nil {
		return OwnedGrant{}, err
	}
	if err := h.recheckOwnedGrant(ctx, grant); err != nil {
		return OwnedGrant{}, err
	}
	return grant, sendGrantFrame(stream, grantConfirmKind, grant.Digest[:])
}

func (h *Handle) acceptGrant(ctx context.Context, stream grantStream, a GrantAttempt) (OwnedGrant, error) {
	if _, err := rand.Read(a.Challenge[:]); err != nil {
		return OwnedGrant{}, errors.WithStack(err)
	}
	request, err := h.owner.grants.RequestGrant(ctx, a)
	if err != nil || ctx.Err() != nil || !validGrantBlob(request) {
		return OwnedGrant{}, ErrDenied
	}
	request = bytes.Clone(request)
	if err := sendGrantFrame(stream, grantRequestKind, a.Challenge[:], request); err != nil {
		return OwnedGrant{}, err
	}
	nonce, record, err := recvGrantBlob(stream, grantOfferKind)
	if err != nil {
		return OwnedGrant{}, err
	}
	claims, err := h.owner.grants.AcceptGrant(ctx, a, nonce, request, bytes.Clone(record))
	if err != nil {
		return OwnedGrant{}, ErrDenied
	}
	grant := makeOwnedGrant(a, nonce, claims, record)
	if err := h.recheckOwnedGrant(ctx, grant); err != nil {
		return OwnedGrant{}, err
	}
	if err := sendGrantFrame(stream, grantAckKind, grant.Digest[:]); err != nil {
		return OwnedGrant{}, err
	}
	return grant, recvGrantDigest(stream, grantConfirmKind, grant.Digest)
}

func makeOwnedGrant(a GrantAttempt, nonce Nonce, claims GrantClaims, record []byte) OwnedGrant {
	return OwnedGrant{GrantAttempt: a, LeaderNonce: nonce, Claims: claims, Digest: sha256.Sum256(record)}
}

func (h *Handle) grantCurrent(ctx context.Context, a GrantAttempt) bool {
	h.owner.mu.Lock()
	defer h.owner.mu.Unlock()
	return ctx.Err() == nil && h.grantAllowedLocked(a)
}

func (h *Handle) recheckOwnedGrant(ctx context.Context, grant OwnedGrant) error {
	if !validGrantClaims(grant.Claims) || !h.grantCurrent(ctx, grant.GrantAttempt) {
		return ErrDenied
	}
	if h.owner.grants.RecheckGrant(ctx, grant) != nil || !h.grantCurrent(ctx, grant.GrantAttempt) {
		return ErrDenied
	}
	return nil
}

func validGrantClaims(c GrantClaims) bool {
	return c.LeaderTerm != 0 && c.Barrier != 0 && c.AppliedAdd != (raftbootstrap.Digest{})
}

func (h *Handle) finishGrant(ctx context.Context, stream grantStream, grant OwnedGrant) error {
	var extra wire.Frame
	if !errors.Is(stream.RecvMsg(&extra), io.EOF) {
		return ErrDenied
	}
	if err := h.recheckOwnedGrant(ctx, grant); err != nil {
		return err
	}
	h.owner.mu.Lock()
	defer h.owner.mu.Unlock()
	if ctx.Err() != nil || !h.grantAllowedLocked(grant.GrantAttempt) || h.s.grant != nil {
		return ErrDenied
	}
	h.s.grant = &grant
	return nil
}
