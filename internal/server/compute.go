package server

import (
	"context"
	"crypto/tls"
	"flag"
	"net"
	"strconv"
	"time"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

type computeFlags struct {
	address, clientName, prefix string
	writes                      bool
	files                       internal.ComputeTLSFiles
	resolved                    *computeConfig
}

type computeConfig struct {
	address string
	tls     *tls.Config
	policy  adapter.ComputeReadPolicy
	writes  bool
}

func (f *computeFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.address, "computeAddress", "", "Dedicated compute data gRPC host:port (storageOnly, disabled by default)")
	fs.StringVar(&f.files.Cert, "computeTLSCert", "", "Storage data listener TLS certificate file")
	fs.StringVar(&f.files.Key, "computeTLSKey", "", "Storage data listener TLS private key file")
	fs.StringVar(&f.files.CA, "computeClientCA", "", "Dedicated compute client CA file")
	fs.StringVar(&f.clientName, "computeClientName", "", "Allowed compute certificate DNS SAN")
	fs.BoolVar(&f.writes, "computeRedisWrites", false, "Grant single-key writes to the compute listener identity and Redis prefix")
	fs.StringVar(&f.prefix, "computeRedisPrefix", "", "Reserved Redis key prefix including legacy bare strings (e.g. cache:)")
}

func (f *computeFlags) resolve(storageOnly bool) error {
	f.resolved = nil
	if *f == (computeFlags{}) {
		return nil
	}
	if !storageOnly {
		return errors.New("--computeAddress requires --storageOnly")
	}
	_, port, err := net.SplitHostPort(f.address)
	if err != nil {
		return errors.Wrap(err, "invalid --computeAddress")
	}
	const portBits = 16
	if _, err := strconv.ParseUint(port, 10, portBits); err != nil {
		return errors.Wrap(err, "invalid --computeAddress port")
	}
	policy, err := adapter.NewComputeReadPolicy(f.prefix)
	if err != nil {
		return errors.WithStack(err)
	}
	cfg, err := f.files.ServerTLS(f.clientName)
	if err != nil {
		return errors.WithStack(err)
	}
	f.resolved = &computeConfig{address: f.address, tls: cfg, policy: policy, writes: f.writes}
	return nil
}

func (r *runtimeServerRunner) computePrepared() bool {
	return r.compute == nil || (r.computeListener != nil && r.computeServer != nil)
}

func (r *runtimeServerRunner) prepareComputeListener() error {
	if r.compute == nil {
		return nil
	}
	lis, err := r.lc.Listen(r.ctx, "tcp", r.compute.address)
	if err != nil {
		return errors.Wrap(err, "listen on compute data address")
	}
	const (
		maxConnections       = 32
		streamsPerConnection = 8
		headerLimit          = 16 << 10
	)
	r.computeListener = internal.NewComputeListener(lis, maxConnections)
	// Deliberately independent of the node server's service registry,
	// fallback codec, peer sessions and administrative credentials.
	r.computeServer = grpc.NewServer(
		grpc.Creds(internal.ComputeServerCredentials(r.compute.tls)),
		grpc.MaxRecvMsgSize(adapter.ComputeMaxRequestBytes),
		grpc.MaxSendMsgSize(adapter.ComputeMaxReplyBytes),
		grpc.MaxConcurrentStreams(streamsPerConnection),
		grpc.MaxHeaderListSize(headerLimit),
		grpc.ConnectionTimeout(adapter.ComputeTimeout),
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: time.Minute}),
		grpc.WaitForHandlers(true),
		grpc.UnaryInterceptor(computeReady(r.publicKVGate)),
	)
	admission := clusterbootstrap.BootstrapRequestAdmissionForCoordinator(r.coordinate)
	pb.RegisterComputeReadServer(r.computeServer, adapter.NewComputeReadServer(
		r.compute.policy, r.shardStore, r.coordinate, r.readTracker, admission))
	if r.compute.writes {
		pb.RegisterComputeWriteServer(r.computeServer, adapter.NewComputeWriteServer(
			r.compute.policy, r.shardStore, r.coordinate, r.readTracker, admission, r.publicKVGate.Blocked))
	}
	return nil
}

func computeReady(gate *clusterbootstrap.StartupPublicKVGate) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if gate.Blocked() {
			return nil, errors.WithStack(status.Error(codes.Unavailable, "storage not ready"))
		}
		reply, err := handler(ctx, req)
		if gate.Blocked() {
			return nil, errors.WithStack(status.Error(codes.Unavailable, "storage not ready"))
		}
		return reply, err
	}
}

func runComputeServer(ctx context.Context, eg *errgroup.Group, server *grpc.Server, lis net.Listener) {
	eg.Go(func() error {
		<-ctx.Done()
		server.Stop()
		return nil
	})
	eg.Go(func() error {
		err := server.Serve(lis)
		if errors.Is(err, grpc.ErrServerStopped) || errors.Is(err, net.ErrClosed) {
			return nil
		}
		return errors.WithStack(err)
	})
}
