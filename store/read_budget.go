package store

import (
	"context"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// ErrReadBudgetExceeded is local to a read. It does not indicate corruption
// or an invalid snapshot.
var ErrReadBudgetExceeded = errors.New("store: read byte budget exceeded")

type readBudgetKey struct{}

// ReadByteBudget bounds materialized data across all probes and pages in a
// request. A nil budget keeps the normal unrestricted store behavior.
type ReadByteBudget struct {
	remaining atomic.Int64
}

func WithReadByteBudget(ctx context.Context, limit int) context.Context {
	b := &ReadByteBudget{}
	b.remaining.Store(int64(max(0, limit)))
	return context.WithValue(ctx, readBudgetKey{}, b)
}

func ReadBudgetFromContext(ctx context.Context) *ReadByteBudget {
	b, _ := ctx.Value(readBudgetKey{}).(*ReadByteBudget)
	return b
}

func (b *ReadByteBudget) Remaining() int {
	return int(b.remaining.Load())
}

// Reserve charges bytes before an allocation, including data later discarded.
func (b *ReadByteBudget) Reserve(n int) error {
	if b == nil {
		return nil
	}
	for {
		left := b.remaining.Load()
		if n < 0 || int64(n) > left {
			return ErrReadBudgetExceeded
		}
		if b.remaining.CompareAndSwap(left, left-int64(n)) {
			return nil
		}
	}
}

// LazyValue.Len includes the envelope and does not fetch out-of-line values.
func (b *ReadByteBudget) reserveStoredValue(it *pebble.Iterator) error {
	if b == nil {
		return nil
	}
	value := it.LazyValue()
	return b.Reserve(value.Len())
}
