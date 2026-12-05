package kv

import (
	"bytes"
	"context"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// ReverseKeyScanOptions identifies the scope of a key-only reverse scan.
type ReverseKeyScanOptions struct {
	GroupID          uint64
	ReadRouteVersion uint64
	RouteStart       []byte
	RouteEnd         []byte
	RequireReadFence bool
}

type fencedReverseKeyRowScanner interface {
	ReverseScanKeyRowsAtWithReadFence(context.Context, []byte, []byte, int, uint64, ReverseKeyScanOptions) ([]*store.KVPair, error)
}

// ReverseScanKeyRows reads keys in descending order at the request snapshot.
func (r *ReadRequest) ReverseScanKeyRows(ctx context.Context, snapshot ReadSnapshot, start, end []byte, limit int, opts ReverseKeyScanOptions) ([]*store.KVPair, error) {
	return withReadSnapshot(r, ctx, snapshot, func() error {
		return r.validateRangeScope(snapshot, start, end, opts.GroupID)
	}, func(ts uint64) ([]*store.KVPair, error) {
		if reader, ok := r.st.(fencedReverseKeyRowScanner); ok {
			return reader.ReverseScanKeyRowsAtWithReadFence(ctx, start, end, limit, ts, opts)
		}
		if opts.RequireReadFence || opts.GroupID != 0 || opts.ReadRouteVersion != 0 || routeScanBoundsPresent(opts.RouteStart, opts.RouteEnd) {
			return nil, errors.WithStack(store.ErrNotSupported)
		}
		return reverseScanKeyRows(ctx, r.st, start, end, limit, ts)
	})
}

func reverseScanKeyRows(ctx context.Context, backend any, start, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	reader, ok := backend.(store.ReverseKeyRowScanner)
	if !ok {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	rows, err := reader.ReverseScanKeyRowsAt(ctx, start, end, limit, ts)
	return rows, errors.WithStack(err)
}

// The mode is scoped to a reverse scan request. Range orchestration continues
// to use key rows with the existing route and lock-visibility metadata.
type reverseKeyRowsContextKey struct{}

func withReverseKeyRows(ctx context.Context) context.Context {
	return context.WithValue(ctx, reverseKeyRowsContextKey{}, true)
}

func reverseKeyRowsOnly(ctx context.Context) bool {
	keysOnly, _ := ctx.Value(reverseKeyRowsContextKey{}).(bool)
	return keysOnly
}

func localReverseScanRows(ctx context.Context, st store.MVCCStore, start, end []byte, limit int, ts uint64) ([]*store.KVPair, error) {
	if reverseKeyRowsOnly(ctx) {
		return reverseScanKeyRows(ctx, st, start, end, limit, ts)
	}
	rows, err := st.ReverseScanAt(ctx, start, end, limit, ts)
	return rows, errors.WithStack(err)
}

func rawScanResponseRows(resp *pb.RawScanAtResponse, keysOnly bool) []*store.KVPair {
	rows := make([]*store.KVPair, 0, len(resp.GetKv()))
	for _, pair := range resp.GetKv() {
		if pair == nil {
			continue
		}
		row := &store.KVPair{Key: bytes.Clone(pair.Key)}
		if !keysOnly {
			row.Value = bytes.Clone(pair.Value)
		}
		rows = append(rows, row)
	}
	return rows
}
