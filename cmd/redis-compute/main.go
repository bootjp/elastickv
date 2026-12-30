// Command redis-compute serves authenticated Redis clients without joining Raft.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/internal"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:])
	cancel()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		slog.Error("redis compute stopped", "error", err)
		os.Exit(1)
	}
}

type options struct {
	listen, storage, clientName string
	enableWrites                bool
	redisTLS, storageTLS        internal.ComputeTLSFiles
}

func (o *options) parse(args []string) error {
	fs := flag.NewFlagSet("redis-compute", flag.ContinueOnError)
	fs.BoolVar(&o.enableWrites, "enableWrites", false, "Enable single-key Redis writes with an authorized storage listener")
	fs.StringVar(&o.listen, "listen", "127.0.0.1:6380", "Redis mTLS listen host:port")
	fs.StringVar(&o.storage, "storageAddress", "", "Storage compute data host:port")
	fs.StringVar(&o.storageTLS.CA, "storageCA", "", "Storage data server CA file")
	fs.StringVar(&o.storageTLS.Cert, "computeTLSCert", "", "Compute client TLS certificate file")
	fs.StringVar(&o.storageTLS.Key, "computeTLSKey", "", "Compute client TLS private key file")
	fs.StringVar(&o.redisTLS.Cert, "redisTLSCert", "", "Redis listener TLS certificate file")
	fs.StringVar(&o.redisTLS.Key, "redisTLSKey", "", "Redis listener TLS private key file")
	fs.StringVar(&o.redisTLS.CA, "redisClientCA", "", "Redis client CA file")
	fs.StringVar(&o.clientName, "redisClientName", "", "Allowed Redis client certificate DNS SAN")
	if err := fs.Parse(args); err != nil {
		return errors.WithStack(err)
	}
	if fs.NArg() != 0 || o.listen == "" {
		return errors.New("expected flags and a Redis listen address")
	}
	host, port, err := net.SplitHostPort(o.storage)
	if err != nil || host == "" || strings.ContainsAny(host, "/?#@") {
		return errors.New("--storageAddress requires host:port")
	}
	const portBits = 16
	if n, err := strconv.ParseUint(port, 10, portBits); err != nil || n == 0 {
		return errors.New("invalid --storageAddress port")
	}
	return nil
}

func run(ctx context.Context, args []string) error {
	var opts options
	if err := opts.parse(args); err != nil {
		return err
	}
	frontend, err := opts.redisTLS.ServerTLS(opts.clientName)
	if err != nil {
		return errors.Wrap(err, "Redis listener")
	}
	backend, err := opts.storageTLS.ClientTLS()
	if err != nil {
		return errors.Wrap(err, "storage connection")
	}
	conn, err := grpc.NewClient("passthrough:///"+opts.storage,
		grpc.WithTransportCredentials(credentials.NewTLS(backend)),
		grpc.WithDisableRetry(), grpc.WithDisableServiceConfig(),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(adapter.ComputeMaxRequestBytes), grpc.MaxCallRecvMsgSize(adapter.ComputeMaxReplyBytes)))
	if err != nil {
		return errors.Wrap(err, "storage connection")
	}
	defer conn.Close()
	var lc net.ListenConfig
	lis, err := lc.Listen(ctx, "tcp", opts.listen)
	if err != nil {
		return errors.Wrap(err, "Redis listen")
	}
	const maxClients = 64
	client := adapter.RedisComputeClient{Read: pb.NewComputeReadClient(conn)}
	if opts.enableWrites {
		client.Write = pb.NewComputeWriteClient(conn)
	}
	slog.Info("redis compute listening", "address", lis.Addr().String(), "writes", opts.enableWrites)
	return serve(ctx, internal.NewComputeListener(lis, maxClients), frontend, client)
}

func serve(parent context.Context, lis net.Listener, cfg *tls.Config, client adapter.RedisComputeClient) error {
	ctx, cancel := context.WithCancel(parent)
	var clients sync.WaitGroup
	stop := context.AfterFunc(ctx, func() { _ = lis.Close() })
	defer func() {
		stop()
		cancel()
		_ = lis.Close()
		clients.Wait()
	}()
	for {
		raw, err := lis.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return errors.Wrap(err, "accept Redis connection")
		}
		clients.Go(func() {
			defer raw.Close()
			stopClient := context.AfterFunc(ctx, func() { _ = raw.Close() })
			defer stopClient()
			serveClient(ctx, raw, cfg, client)
		})
	}
}
