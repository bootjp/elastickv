package internal

import (
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/credentials"
)

type computeTestPeer struct {
	net.Conn
	addr net.Addr
}

func (p computeTestPeer) RemoteAddr() net.Addr { return p.addr }

type computeTestListener struct {
	net.Listener
	queued []net.Conn
}

func (l *computeTestListener) Accept() (net.Conn, error) {
	if len(l.queued) == 0 {
		return nil, net.ErrClosed
	}
	c := l.queued[0]
	l.queued = l.queued[1:]
	return c, nil
}

func (l *computeTestListener) Close() error { return nil }

func (l *computeTestListener) queue(t *testing.T, ip string) net.Conn {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	require.NoError(t, b.SetReadDeadline(time.Now().Add(5*time.Second)))
	l.queued = append(l.queued, computeTestPeer{a, &net.TCPAddr{IP: net.ParseIP(ip)}})
	return b
}

func TestComputeListenerSeparateCapacity(t *testing.T) {
	t.Parallel()
	transport := &computeTestListener{}
	transport.queue(t, "192.0.2.1")
	transport.queue(t, "192.0.2.2")
	lis := NewComputeListener(transport, 1)
	defer lis.Close()
	first, err := lis.Accept()
	require.NoError(t, err)
	defer first.Close()
	accepted := make(chan error, 1)
	go func() {
		c, err := lis.Accept()
		if err == nil {
			_ = c.Close()
		}
		accepted <- err
	}()
	select {
	case err := <-accepted:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("a pending handshake consumed the sole authenticated session slot")
	}
}

func TestComputeListenerSourceLimits(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ first, same, other string }{
		{"192.0.2.1", "::ffff:192.0.2.1", "192.0.2.2"},
		{"2001:db8::1", "2001:db8::2", "2001:db8:0:1::1"},
	} {
		t.Run(tc.first, func(t *testing.T) {
			transport := &computeTestListener{}
			lis := NewComputeListener(transport, 1)
			defer lis.Close()
			for range maxSourceHandshakes {
				transport.queue(t, tc.first)
			}
			refused := transport.queue(t, tc.same)
			transport.queue(t, tc.other)
			var first net.Conn
			for range maxSourceHandshakes {
				c, err := lis.Accept()
				require.NoError(t, err)
				first = c
			}
			other, err := lis.Accept()
			require.NoError(t, err)
			addr, ok := other.RemoteAddr().(*net.TCPAddr)
			require.True(t, ok)
			require.Equal(t, tc.other, addr.IP.String())
			_, err = refused.Read(make([]byte, 1))
			require.ErrorIs(t, err, io.EOF)
			require.NoError(t, admitComputeSession(first))
			defer first.Close()
			transport.queue(t, tc.same)
			next, err := lis.Accept()
			require.NoError(t, err)
			require.Error(t, admitComputeSession(next), "authenticated pool is full")
			require.NoError(t, next.Close())
			require.NoError(t, first.Close())
			require.NoError(t, first.Close())
			require.NoError(t, admitComputeSession(other))
			require.Error(t, admitComputeSession(other))
			require.NoError(t, other.Close())
		})
	}
}

func TestComputeListenerGlobalLimitAndShutdown(t *testing.T) {
	t.Parallel()
	transport := &computeTestListener{}
	lis := NewComputeListener(transport, 1)
	active := transport.queue(t, "192.0.2.1")
	session, err := lis.Accept()
	require.NoError(t, err)
	require.NoError(t, admitComputeSession(session))
	invalid := transport.queue(t, "invalid")
	for i := range maxComputeHandshakes {
		transport.queue(t, fmt.Sprintf("192.0.2.%d", i+1))
	}
	pending := make([]net.Conn, maxComputeHandshakes)
	for i := range pending {
		pending[i], err = lis.Accept()
		require.NoError(t, err)
	}
	_, err = invalid.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	excess := transport.queue(t, "198.51.100.1")
	_, err = lis.Accept()
	require.ErrorIs(t, err, net.ErrClosed)
	_, err = excess.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, lis.Close())
	for _, conn := range pending {
		require.Error(t, admitComputeSession(conn))
		require.NoError(t, conn.Close())
	}
	require.NoError(t, active.SetDeadline(time.Now().Add(time.Second)), "transport still owns active session")
	require.NoError(t, session.Close())
}

func TestComputeListenerConcurrentClose(t *testing.T) {
	t.Parallel()
	transport := &computeTestListener{}
	lis := NewComputeListener(transport, 1)
	defer lis.Close()
	for i := range 32 {
		transport.queue(t, fmt.Sprintf("192.0.2.%d", i+1))
		c, err := lis.Accept()
		require.NoError(t, err)
		var wg sync.WaitGroup
		wg.Go(func() { _ = admitComputeSession(c) })
		wg.Go(func() { _ = c.Close() })
		wg.Go(func() { _ = c.Close() })
		wg.Wait()
		require.Error(t, admitComputeSession(c))
	}
	pool, ok := lis.(*computeListener)
	require.True(t, ok)
	require.Empty(t, pool.sources)
	require.Empty(t, pool.pending)
	require.Zero(t, pool.sessions)
}

func TestComputeCredentialsClone(t *testing.T) {
	t.Parallel()
	ca := testutil.NewComputeCA(t)
	cert, key := ca.Issue(t, "storage.example", x509.ExtKeyUsageServerAuth)
	server, err := (ComputeTLSFiles{CA: ca.Path, Cert: cert, Key: key}).ServerTLS("compute.example")
	require.NoError(t, err)
	cert, key = ca.Issue(t, "compute.example", x509.ExtKeyUsageClientAuth)
	client, err := (ComputeTLSFiles{CA: ca.Path, Cert: cert, Key: key}).ClientTLS()
	require.NoError(t, err)
	creds := ComputeServerCredentials(server)
	transport := &computeTestListener{}
	lis := NewComputeListener(transport, 1)
	defer lis.Close()
	for i, serverCreds := range []credentials.TransportCredentials{creds, creds.Clone()} {
		peer := transport.queue(t, "192.0.2.1")
		raw, err := lis.Accept()
		require.NoError(t, err)
		defer raw.Close()
		require.NoError(t, raw.SetDeadline(time.Now().Add(5*time.Second)))
		done := make(chan error, 1)
		go func() {
			_, _, err := credentials.NewTLS(client).ClientHandshake(t.Context(), "storage.example", peer)
			done <- err
		}()
		conn, info, err := serverCreds.ServerHandshake(raw)
		require.NoError(t, <-done)
		if i == 0 {
			require.NoError(t, err)
			require.NotNil(t, conn)
			tlsInfo, ok := info.(credentials.TLSInfo)
			require.True(t, ok)
			require.Equal(t, "h2", tlsInfo.State.NegotiatedProtocol)
		} else {
			require.Error(t, err)
			require.Nil(t, conn)
			require.Nil(t, info)
		}
	}
}
