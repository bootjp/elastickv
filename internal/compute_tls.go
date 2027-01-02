package internal

import (
	"crypto/tls"
	"crypto/x509"
	"os"
	"regexp"
	"slices"

	"github.com/cockroachdb/errors"
)

// ComputeTLSFiles is independent of the process-wide node transport.
// CA is the explicit trust bundle for the other end of this hop.
type ComputeTLSFiles struct {
	CA, Cert, Key string
}

func (f ComputeTLSFiles) load() (*tls.Config, *x509.CertPool, error) {
	if f.CA == "" || f.Cert == "" || f.Key == "" {
		return nil, nil, errors.New("compute TLS requires CA, certificate and key files")
	}
	pair, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, nil, errors.Wrap(err, "load compute TLS identity")
	}
	pem, err := os.ReadFile(f.CA)
	if err != nil {
		return nil, nil, errors.Wrap(err, "read compute TLS CA")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, nil, errors.New("compute TLS CA contains no certificates")
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair}}, roots, nil
}

var computeClientDNSName = regexp.MustCompile("^[a-zA-Z0-9]([a-zA-Z0-9.-]*[a-zA-Z0-9])?$")

// ServerTLS pins the client DNS SAN in addition to normal client certificate
// verification. A wildcard certificate cannot assert the configured name.
func (f ComputeTLSFiles) ServerTLS(clientName string) (*tls.Config, error) {
	if !computeClientDNSName.MatchString(clientName) {
		return nil, errors.New("compute TLS requires an exact client DNS name")
	}
	cfg, roots, err := f.load()
	if err != nil {
		return nil, err
	}
	cfg.ClientAuth = tls.RequireAndVerifyClientCert
	cfg.ClientCAs = roots
	cfg.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.VerifiedChains) == 0 || !slices.Contains(state.VerifiedChains[0][0].DNSNames, clientName) {
			return errors.New("unexpected compute client identity")
		}
		return nil
	}
	return cfg, nil
}

// ClientTLS uses the storage address as the TLS server name.
func (f ComputeTLSFiles) ClientTLS() (*tls.Config, error) {
	cfg, roots, err := f.load()
	if err != nil {
		return nil, err
	}
	cfg.RootCAs = roots
	return cfg, nil
}
