package kv

import (
	"context"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
)

func readRawPoint(ctx context.Context, conn grpc.ClientConnInterface, req *pb.RawGetRequest) (store.VersionedValue, error) {
	resp, err := callRawRead(ctx, req, pb.NewRawKVClient(conn).RawGet)
	if err != nil {
		return store.VersionedValue{}, errors.WithStack(err)
	}
	if req.NeedCommitTs {
		return decodeRawPointVersion(resp)
	}
	// Older nodes may omit Exists when returning a value.
	if !resp.GetExists() && resp.GetValue() == nil {
		return store.VersionedValue{}, store.ErrKeyNotFound
	}
	return store.VersionedValue{Value: resp.GetValue()}, nil
}

func decodeRawPointVersion(resp *pb.RawGetResponse) (store.VersionedValue, error) {
	if resp.GetMissing() && !resp.GetExists() && len(resp.GetValue()) == 0 {
		return store.VersionedValue{}, store.ErrKeyNotFound
	}
	if ts := CASPredicateTS(resp.GetCommitTs(), resp.GetScopedVersion()); ts != 0 && resp.GetExists() {
		return store.VersionedValue{TS: ts, Value: resp.GetValue(), ScopedVersion: resp.GetScopedVersion()}, nil
	}
	return store.VersionedValue{}, store.ErrNotSupported
}
