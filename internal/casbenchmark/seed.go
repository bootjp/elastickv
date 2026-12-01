package casbenchmark

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/bootjp/elastickv/kv"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const MaxSeedKeys = 256
const MaxKeys = 65536
const maxSeedWireBytes = 64 * 1024
const keyDigits = 6

type SeedRequest struct {
	Prefix string `json:"prefix"`
	First  uint32 `json:"first"`
	Count  uint32 `json:"count"`
	Value  []byte `json:"value"`
}

type SeedResponse struct {
	CommitTS uint64 `json:"commit_ts,string"`
}

func (r SeedRequest) validate() error {
	if !strings.HasPrefix(r.Prefix, "bench1535/") || !strings.HasSuffix(r.Prefix, "/") || len(r.Prefix) > maxKeyBytes-keyDigits {
		return errors.WithStack(status.Error(codes.InvalidArgument, "invalid seed key prefix"))
	}
	if r.Count == 0 || r.Count > MaxSeedKeys || r.First > MaxKeys-r.Count || len(r.Value) > maxValueBytes {
		return errors.WithStack(status.Error(codes.InvalidArgument, "invalid seed batch bounds"))
	}
	return nil
}

func (f *Frontend) seed(server any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	req := new(wrapperspb.BytesValue)
	if err := decode(req); err != nil {
		return nil, errors.WithStack(err)
	}
	next := func(ctx context.Context, _ any) (any, error) {
		return f.owned(ctx, func(owned context.Context) (any, error) {
			input, err := parseSeed(req.Value)
			if err != nil {
				return nil, err
			}
			response, err := f.seedCore(owned, input)
			if err != nil {
				return nil, err
			}
			body, err := json.Marshal(response)
			if err != nil {
				return nil, errors.WithStack(err)
			}
			return wrapperspb.Bytes(body), nil
		})
	}
	if interceptor == nil {
		return next(ctx, req)
	}
	return interceptor(ctx, req, &grpc.UnaryServerInfo{Server: server, FullMethod: Prefix + "Seed"}, next)
}

func parseSeed(body []byte) (SeedRequest, error) {
	var input SeedRequest
	if len(body) > maxSeedWireBytes {
		return input, errors.WithStack(status.Error(codes.InvalidArgument, "seed request too large"))
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return input, errors.WithStack(status.Error(codes.InvalidArgument, "invalid seed request"))
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return input, errors.WithStack(status.Error(codes.InvalidArgument, "trailing seed data"))
	}
	return input, input.validate()
}

func (f *Frontend) seedCore(ctx context.Context, input SeedRequest) (SeedResponse, error) {
	r := kv.NewReadRequest(ctx, f.coord, f.store, f.tracker)
	defer r.Close()
	keys := make([][]byte, 0, input.Count)
	elems := make([]*kv.Elem[kv.OP], 0, input.Count)
	for index := input.First; index < input.First+input.Count; index++ {
		key := []byte(fmt.Sprintf("%s%06d", input.Prefix, index))
		keys = append(keys, key)
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Put, Key: key, Value: input.Value})
	}
	snapshot, err := r.Latest(r.Context(), "benchmark seed", keys...)
	if err != nil {
		return SeedResponse{}, errors.WithStack(err)
	}
	stamp := snapshot.TransactionTimestamp()
	reply, err := kv.DispatchWithLeaderIssuedCommitTS(stamp.WithDispatchVoucher(r.Context()), f.coord, &kv.OperationGroup[kv.OP]{IsTxn: true, StartTS: stamp.Timestamp(), Elems: elems})
	if err != nil {
		return SeedResponse{}, submissionError(err)
	}
	if reply == nil || reply.CommitTS == 0 {
		return SeedResponse{}, errors.WithStack(status.Error(codes.Unknown, "missing seed commit proof"))
	}
	return SeedResponse{CommitTS: reply.CommitTS}, nil
}
