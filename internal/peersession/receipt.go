package peersession

import (
	"context"
	"sync"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
)

// Receipt seals the decoded routing/traffic classification of ONE successfully
// received stream message. It is not a replicated apply receipt or a grant.
// Capture immediately after RecvMsg, before the next receive; Check revalidates
// at install/enqueue/result without re-consuming a stateful metadata decoder.
type Receipt struct {
	handle  *Handle
	message Message
	method  string
	grant   *OwnedGrant
}

// LocalGeneration is the local projection sealed into the accepted session.
// It is not the generation asserted by the remote peer.
func (r *Receipt) LocalGeneration() uint64 {
	if r == nil || r.handle == nil || r.handle.s == nil {
		return 0
	}
	return r.handle.s.local.Generation
}

func (r *Receipt) Check(ctx context.Context) error {
	if r == nil || r.handle == nil {
		return ErrDenied
	}
	grant, err := r.handle.validateMessage(ctx, r.message, false)
	if err != nil {
		return err
	}
	if grant != r.grant {
		return ErrDenied
	}
	return nil
}

// WithAdmission serializes a bounded terminal admission with session revocation.
// The action must not call Owner APIs, perform I/O, or wait for other goroutines.
// Catch-up is admitted only with the exact owned grant sealed at receive time.
// Validation-only authorizers cannot provide a grant for terminal admission.
func (r *Receipt) WithAdmission(ctx context.Context, action func() error) error {
	if r == nil || r.handle == nil || !r.handle.owned() || action == nil {
		return ErrDenied
	}
	h := r.handle
	h.owner.mu.Lock()
	defer h.owner.mu.Unlock()
	if ctx.Err() != nil {
		return errors.WithStack(ctx.Err())
	}
	if r.message.Traffic == Catchup && (r.grant == nil || h.s.grant != r.grant) {
		return ErrDenied
	}
	if err := h.authorizationLocked(r.message, false); err != nil {
		return ErrDenied
	}
	return action()
}

type capturedReceiptKey struct{}

// CaptureReceived freezes the current unary/stream receipt before the next Recv.
func (o *Owner) CaptureReceived(ctx context.Context) (context.Context, error) {
	r, err := o.Received(ctx)
	if err != nil {
		return nil, err
	}
	return context.WithValue(ctx, capturedReceiptKey{}, r), nil
}

func CapturedReceipt(ctx context.Context) *Receipt {
	r, _ := ctx.Value(capturedReceiptKey{}).(*Receipt)
	return r
}
func (r *Receipt) Message() Message {
	if r == nil {
		return Message{}
	}
	return r.message
}

type receiptKey struct{}
type receiptSlot struct {
	mu    sync.Mutex
	value *Receipt
}

func (s *receiptSlot) set(r *Receipt) { s.mu.Lock(); defer s.mu.Unlock(); s.value = r }
func (s *receiptSlot) get() *Receipt  { s.mu.Lock(); defer s.mu.Unlock(); return s.value }

// Received requires BOTH the native authenticated server context and this
// interceptor's private per-stream slot; no caller-provided receipt is accepted.
func (o *Owner) Received(ctx context.Context) (*Receipt, error) {
	method, ok := grpc.Method(ctx)
	if !ok {
		return nil, ErrDenied
	}
	h, err := o.incoming(ctx, method)
	if err != nil {
		return nil, err
	}
	slot, ok := ctx.Value(receiptKey{}).(*receiptSlot)
	if !ok || slot == nil {
		return nil, ErrDenied
	}
	r := slot.get()
	if r == nil || r.method != method || r.handle.c != h.c || r.handle.s != h.s {
		return nil, ErrDenied
	}
	if err := r.Check(ctx); err != nil {
		return nil, err
	}
	return r, nil
}
