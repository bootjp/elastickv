package internal_test

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
)

func TestComputeMTLS(t *testing.T) {
	t.Parallel()
	const allowed = "compute.example"
	ca := testutil.NewComputeCA(t)
	cert, key := ca.Issue(t, "storage.example", x509.ExtKeyUsageServerAuth)
	files := internal.ComputeTLSFiles{CA: ca.Path, Cert: cert, Key: key}
	for _, name := range []string{"", "*", "*.example", "compute.example "} {
		_, err := files.ServerTLS(name)
		require.Error(t, err)
	}
	cfg, err := files.ServerTLS(allowed)
	require.NoError(t, err)
	require.EqualValues(t, tls.VersionTLS13, cfg.MinVersion)
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	s.TLS = cfg
	s.StartTLS()
	defer s.Close()
	for _, tc := range []struct {
		name string
		ca   *testutil.ComputeCA
		ok   bool
	}{
		{allowed, ca, true}, {"other.example", ca, false}, {"*.example", ca, false},
		{allowed, testutil.NewComputeCA(t), false}, {"", ca, false},
	} {
		cert, key := tc.ca.Issue(t, tc.name, x509.ExtKeyUsageClientAuth)
		client, err := (internal.ComputeTLSFiles{CA: ca.Path, Cert: cert, Key: key}).ClientTLS()
		require.NoError(t, err)
		if tc.name == "" {
			client.Certificates = nil
		}
		transport := &http.Transport{TLSClientConfig: client}
		defer transport.CloseIdleConnections()
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.URL, nil)
		require.NoError(t, err)
		response, err := (&http.Client{Transport: transport, Timeout: 5 * time.Second}).Do(request)
		if !tc.ok {
			require.Error(t, err)
			continue
		}
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		require.Equal(t, http.StatusNoContent, response.StatusCode)
	}
}
