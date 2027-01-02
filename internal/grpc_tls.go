package internal

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"os"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/credentials"
)

type grpcTLSCredentials struct {
	server      credentials.TransportCredentials
	client      credentials.TransportCredentials
	requirePeer bool
}

var grpcTLS atomic.Pointer[grpcTLSCredentials]

// GRPCTLSConfig applies to ordinary group listeners and their peer dials.
// Protected runtimes own the transport for each group.
type GRPCTLSConfig struct {
	CAFile, CertFile, KeyFile string
	PeerAuth, ServerName      string
}

const (
	GRPCPeerAuthOff      = "off"
	grpcPeerAuthOptional = "optional"
	grpcPeerAuthRequired = "required"
)

// UsesPeerOptions reports settings that a protected runtime cannot honor.
func (c GRPCTLSConfig) UsesPeerOptions() bool {
	return c.ServerName != "" || (c.PeerAuth != "" && c.PeerAuth != GRPCPeerAuthOff)
}

// ConfigureGRPCTLS preserves the server-authenticated TLS startup API.
func ConfigureGRPCTLS(caPath, certPath, keyPath string) error {
	install, err := (GRPCTLSConfig{CAFile: caPath, CertFile: certPath, KeyFile: keyPath}).Prepare()
	if err != nil {
		return err
	}
	install()
	return nil
}

// Prepare loads and checks one credential pair without publishing it.
// Call the returned function after the remaining startup checks succeed.
// An empty configuration selects plaintext at that same boundary.
func (c GRPCTLSConfig) Prepare() (func(), error) {
	if c.CAFile == "" && c.CertFile == "" && c.KeyFile == "" && !c.UsesPeerOptions() {
		return func() { grpcTLS.Store(nil) }, nil
	}
	pair, err := c.credentials()
	if err != nil {
		return nil, err
	}
	return func() { grpcTLS.Store(pair) }, nil
}

func (c GRPCTLSConfig) validateFiles() error {
	switch c.PeerAuth {
	case "", GRPCPeerAuthOff:
	case grpcPeerAuthOptional, grpcPeerAuthRequired:
		if c.CAFile == "" {
			return errors.New("--grpcTLSPeerAuth requires a dedicated --grpcTLSCAFile")
		}
	default:
		return errors.New("--grpcTLSPeerAuth must be off, optional or required")
	}
	if c.CertFile == "" || c.KeyFile == "" {
		return errors.New("gRPC TLS requires both certificate and key files")
	}
	return nil
}

func (c GRPCTLSConfig) credentials() (*grpcTLSCredentials, error) {
	if err := c.validateFiles(); err != nil {
		return nil, err
	}
	cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
	if err != nil {
		return nil, errors.Wrap(err, "load gRPC TLS certificate/key")
	}
	client, err := grpcClientTLSConfig(c.CAFile)
	if err != nil {
		return nil, err
	}
	client.ServerName = c.ServerName
	server := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}
	if c.UsesPeerOptions() {
		if err := c.configurePeers(client, server, cert); err != nil {
			return nil, err
		}
	}
	return &grpcTLSCredentials{
		server:      credentials.NewTLS(server),
		client:      credentials.NewTLS(client),
		requirePeer: c.PeerAuth == grpcPeerAuthRequired,
	}, nil
}

func (c GRPCTLSConfig) configurePeers(client, server *tls.Config, cert tls.Certificate) error {
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return errors.Wrap(err, "parse gRPC TLS leaf certificate")
	}
	if c.ServerName != "" {
		if err := leaf.VerifyHostname(c.ServerName); err != nil {
			return errors.Wrap(err, "verify --grpcTLSServerName against local certificate")
		}
	}
	if c.PeerAuth != grpcPeerAuthOptional && c.PeerAuth != grpcPeerAuthRequired {
		return nil
	}
	if err := verifyNodeCertificate(leaf, cert.Certificate[1:], client.RootCAs); err != nil {
		return err
	}
	client.Certificates = []tls.Certificate{cert}
	// Public clients share this listener. Required mode checks the verified
	// chain at peer RPC dispatch, for both unary and streaming calls.
	server.ClientAuth = tls.VerifyClientCertIfGiven
	server.ClientCAs = client.RootCAs
	return nil
}

func verifyNodeCertificate(leaf *x509.Certificate, chain [][]byte, roots *x509.CertPool) error {
	intermediates := x509.NewCertPool()
	for _, raw := range chain {
		cert, err := x509.ParseCertificate(raw)
		if err != nil {
			return errors.Wrap(err, "parse gRPC TLS certificate chain")
		}
		intermediates.AddCert(cert)
	}
	// Verify accepts any requested usage, so verify each purpose separately.
	for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth} {
		_, err := leaf.Verify(x509.VerifyOptions{
			Roots: roots, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{usage},
		})
		if err != nil {
			return errors.Wrap(err, "gRPC peer certificate must be trusted for both client and server authentication")
		}
	}
	return nil
}

// GRPCClientTLSCredentials verifies peers using the given CA or system roots.
// The peer name is taken from the dial target; verification cannot be disabled.
func GRPCClientTLSCredentials(caPath string) (credentials.TransportCredentials, error) {
	cfg, err := grpcClientTLSConfig(caPath)
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(cfg), nil
}

func grpcClientTLSConfig(caPath string) (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if caPath != "" {
		pem, err := os.ReadFile(caPath)
		if err != nil {
			return nil, errors.Wrap(err, "read gRPC TLS CA file")
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("gRPC TLS CA file contains no certificates")
		}
	}
	return cfg, nil
}

// GRPCBearerToken is never sent on an insecure gRPC connection.
type GRPCBearerToken string

func (t GRPCBearerToken) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(t)}, nil
}

func (GRPCBearerToken) RequireTransportSecurity() bool { return true }
