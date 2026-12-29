package internal

import (
	"context"
	"crypto/tls"
	"net"
	"net/netip"
	"sync"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/credentials"
)

const (
	maxComputeHandshakes = 16
	maxSourceHandshakes  = 4
	computeIPv6Prefix    = 64
)

// NewComputeListener reserves maxSessions for authenticated connections.
// Pending handshakes have independent global and per-source bounds.
func NewComputeListener(lis net.Listener, maxSessions int) net.Listener {
	return &computeListener{
		Listener: lis, maxSessions: maxSessions,
		pending: make(map[*computeConn]netip.Addr),
		sources: make(map[netip.Addr]int),
	}
}

type computeListener struct {
	net.Listener
	maxSessions int

	mu       sync.Mutex
	closed   bool
	pending  map[*computeConn]netip.Addr
	sources  map[netip.Addr]int
	sessions int
}

type computeConn struct {
	net.Conn
	listener *computeListener
	once     sync.Once
}

func (l *computeListener) Accept() (net.Conn, error) {
	for {
		raw, err := l.Listener.Accept()
		if err != nil {
			// gRPC checks Temporary directly on the returned network error.
			return nil, &net.OpError{Op: "accept compute connection", Net: "tcp", Err: err}
		}
		if c := l.reserve(raw); c != nil {
			return c, nil
		}
		_ = raw.Close()
	}
}

func (l *computeListener) reserve(raw net.Conn) *computeConn {
	peer, ok := raw.RemoteAddr().(*net.TCPAddr)
	if !ok || peer == nil {
		return nil
	}
	ip := peer.AddrPort().Addr().Unmap().WithZone("")
	if !ip.IsValid() {
		return nil
	}
	if ip.Is6() {
		ip = netip.PrefixFrom(ip, computeIPv6Prefix).Masked().Addr()
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || len(l.pending) >= maxComputeHandshakes || l.sources[ip] >= maxSourceHandshakes {
		return nil
	}
	c := &computeConn{Conn: raw, listener: l}
	l.pending[c] = ip
	l.sources[ip]++
	return c
}

// A tracked connection owns exactly one slot until Close. Only a completed
// mTLS handshake can move it from pending to the authenticated session pool.
func admitComputeSession(raw net.Conn) error {
	c, ok := raw.(*computeConn)
	if !ok {
		return errors.New("compute connection missing handshake admission")
	}
	l := c.listener
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, pending := l.pending[c]; !pending || l.closed || l.sessions >= l.maxSessions {
		return errors.New("compute session unavailable")
	}
	l.releasePendingLocked(c)
	l.sessions++
	return nil
}

func (l *computeListener) releasePendingLocked(c *computeConn) {
	ip := l.pending[c]
	delete(l.pending, c)
	l.sources[ip]--
	if l.sources[ip] == 0 {
		delete(l.sources, ip)
	}
}

func (c *computeConn) Close() error {
	var err error
	c.once.Do(func() {
		l := c.listener
		l.mu.Lock()
		if _, pending := l.pending[c]; pending {
			l.releasePendingLocked(c)
		} else {
			l.sessions--
		}
		l.mu.Unlock()
		err = c.Conn.Close()
	})
	return errors.WithStack(err)
}

func (l *computeListener) Close() error {
	l.mu.Lock()
	l.closed = true
	pending := make([]*computeConn, 0, len(l.pending))
	for c := range l.pending {
		pending = append(pending, c)
	}
	l.mu.Unlock()
	err := l.Listener.Close()
	// Interrupt TLS handshakes. The transport owns authenticated sessions.
	for _, c := range pending {
		_ = c.Close()
	}
	return errors.WithStack(err)
}

// AcceptComputeTLS authenticates a Redis client before admitting commands.
// The caller closes the raw connection on failure.
func AcceptComputeTLS(ctx context.Context, raw net.Conn, cfg *tls.Config) (*tls.Conn, error) {
	conn := tls.Server(raw, cfg)
	if err := conn.HandshakeContext(ctx); err != nil {
		return nil, errors.WithStack(err)
	}
	if err := admitComputeSession(raw); err != nil {
		return nil, err
	}
	return conn, nil
}

// ComputeServerCredentials keeps gRPC's TLS negotiation and AuthInfo intact.
// gRPC closes the underlying connection if ServerHandshake returns an error.
func ComputeServerCredentials(cfg *tls.Config) credentials.TransportCredentials {
	return computeCredentials{credentials.NewTLS(cfg)}
}

type computeCredentials struct {
	credentials.TransportCredentials
}

func (c computeCredentials) Clone() credentials.TransportCredentials {
	return computeCredentials{c.TransportCredentials.Clone()}
}

func (c computeCredentials) ServerHandshake(raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, info, err := c.TransportCredentials.ServerHandshake(raw)
	if err != nil {
		return nil, nil, errors.WithStack(err)
	}
	if err := admitComputeSession(raw); err != nil {
		return nil, nil, err
	}
	return conn, info, nil
}
