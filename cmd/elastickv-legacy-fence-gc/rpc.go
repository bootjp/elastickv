package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"strings"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const rpcTimeout = 5 * time.Second

type clientSet struct {
	token       string
	connections []*grpc.ClientConn
	clients     []pb.LegacyRedisFenceGCClient
	current     int
}

func openClients(opts options) (*clientSet, error) {
	data, err := readSmallFile(opts.token)
	if err != nil {
		return nil, err
	}
	set := &clientSet{token: strings.TrimSpace(string(data))}
	if set.token == "" || strings.ContainsAny(set.token, "\r\n") {
		return nil, errors.New("invalid admin token file")
	}
	creds, err := transport(opts)
	if err != nil {
		return nil, err
	}
	for addr := range strings.SplitSeq(opts.addresses, ",") {
		addr = strings.TrimSpace(addr)
		host, _, err := net.SplitHostPort(addr)
		if err != nil || (opts.plaintext && !net.ParseIP(host).IsLoopback()) {
			set.close()
			return nil, errors.Errorf("invalid admin endpoint %q for selected transport", addr)
		}
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds), grpc.WithDisableRetry())
		if err != nil {
			set.close()
			return nil, errors.WithStack(err)
		}
		set.connections = append(set.connections, conn)
		set.clients = append(set.clients, pb.NewLegacyRedisFenceGCClient(conn))
	}
	return set, nil
}

func transport(opts options) (credentials.TransportCredentials, error) {
	if opts.plaintext {
		if opts.serverName != "" || opts.ca != "" {
			return nil, errors.New("plaintext loopback cannot be combined with TLS flags")
		}
		return insecure.NewCredentials(), nil
	}
	cfg := &tls.Config{ServerName: opts.serverName, MinVersion: tls.VersionTLS12}
	if opts.ca != "" {
		data, err := readSmallFile(opts.ca)
		if err != nil {
			return nil, err
		}
		pool, err := x509.SystemCertPool()
		if err != nil {
			return nil, errors.WithStack(err)
		}
		if !pool.AppendCertsFromPEM(data) {
			return nil, errors.New("TLS CA file contains no usable certificates")
		}
		cfg.RootCAs = pool
	}
	return credentials.NewTLS(cfg), nil
}

func (s *clientSet) close() {
	for _, conn := range s.connections {
		_ = conn.Close()
	}
}

func (s *clientSet) context(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+s.token), rpcTimeout)
}

func queryLeader[T any](ctx context.Context, s *clientSet, call func(context.Context, pb.LegacyRedisFenceGCClient) (T, error)) (T, error) {
	var result T
	var lastErr error
	for offset := range s.clients {
		index := (s.current + offset) % len(s.clients)
		rpcCtx, cancel := s.context(ctx)
		value, err := call(rpcCtx, s.clients[index])
		cancel()
		if err == nil {
			s.current = index
			return value, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			break
		}
	}
	return result, errors.Wrap(lastErr, "query settled group leader")
}

func (s *clientSet) inspect(ctx context.Context, req *pb.InspectLegacyRedisFencesRequest) (*pb.InspectLegacyRedisFencesResponse, error) {
	return queryLeader(ctx, s, func(callCtx context.Context, client pb.LegacyRedisFenceGCClient) (*pb.InspectLegacyRedisFencesResponse, error) {
		return client.Inspect(callCtx, req)
	})
}

func (s *clientSet) progress(ctx context.Context, group uint64, plan []byte) (*pb.LegacyRedisFenceReceipt, error) {
	req := &pb.LegacyRedisFenceProgressRequest{GroupId: group, PlanSha256: plan}
	return queryLeader(ctx, s, func(callCtx context.Context, client pb.LegacyRedisFenceGCClient) (*pb.LegacyRedisFenceReceipt, error) {
		return client.Progress(callCtx, req)
	})
}

func (s *clientSet) apply(ctx context.Context, req *pb.ApplyLegacyRedisFencesRequest) (*pb.LegacyRedisFenceReceipt, error) {
	callCtx, cancel := s.context(ctx)
	defer cancel()
	result, err := s.clients[s.current].Apply(callCtx, req)
	return result, errors.WithStack(err)
}

func waitRate(ctx context.Context, n, rate int) error {
	timer := time.NewTimer(time.Second * time.Duration(n) / time.Duration(rate))
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return errors.WithStack(ctx.Err())
	}
}

type fenceClient interface {
	inspect(context.Context, *pb.InspectLegacyRedisFencesRequest) (*pb.InspectLegacyRedisFencesResponse, error)
	progress(context.Context, uint64, []byte) (*pb.LegacyRedisFenceReceipt, error)
	apply(context.Context, *pb.ApplyLegacyRedisFencesRequest) (*pb.LegacyRedisFenceReceipt, error)
}

const batchSize = store.MaxLegacyRedisFenceBatch
