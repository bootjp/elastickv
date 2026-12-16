package etcd

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	stderrors "errors"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"golang.org/x/sync/singleflight"
	"golang.org/x/time/rate"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const defaultSnapshotChunkSize = 16 << 20

const defaultDispatchTimeout = 5 * time.Second
const defaultSnapshotDispatchTimeout = 30 * time.Minute
const snapshotHeaderTimeout = 5 * time.Second
const snapshotHeaderLimit = 2
const defaultSendStreamReprobeInterval = 30 * time.Second
const sendStreamEnabledEnvVar = "ELASTICKV_RAFT_SEND_STREAM"

// defaultBridgeMaterializeLimit caps the number of bridge-mode snapshot
// materializations that may hold memory concurrently. Each call allocates up
// to fsmMaxInMemPayload; limiting concurrency bounds the aggregate allocation.
const defaultBridgeMaterializeLimit = 1

var (
	errTransportPeerUnknown      = errors.New("etcd raft peer is not configured")
	errTransportHandlerNil       = errors.New("etcd raft transport handler is not configured")
	errPeerProposalForbidden     = errors.New("etcd raft peer proposal forwarding is disabled")
	errSnapshotMetadataNil       = errors.New("etcd raft snapshot metadata is required")
	errSnapshotMetadataDuplicate = errors.New("etcd raft snapshot metadata was sent more than once")
	errSnapshotMessageNil        = errors.New("etcd raft snapshot message is required")
	errSnapshotStreamShort       = errors.New("etcd raft snapshot stream closed before final chunk")
	errSnapshotDispatchBusy      = errors.New("etcd raft snapshot dispatch already in progress")
	errReceivedFSMSnapshotStale  = errors.New("etcd raft received fsm snapshot is stale")
	errPeerStreamClosed          = errors.New("etcd raft SendStream closed")
	errSendStreamDisabled        = errors.New("etcd raft SendStream is disabled")
)

var grpcNewClient = grpc.NewClient

type MessageHandler func(context.Context, raftpb.Message) error

// TransportStats is a monotonic snapshot of successful streaming transport
// activity. The counters are observational only: no dispatch or retry decision
// depends on them.
type TransportStats struct {
	SendStreamOpens      uint64
	SendStreamReconnects uint64
	SendStreamMessages   uint64
	SnapshotStreamSends  uint64
	SnapshotPayloadBytes uint64
}

type peerStream struct {
	mu     sync.Mutex
	stream pb.EtcdRaft_SendStreamClient
	cancel context.CancelFunc
	gate   context.Context
	done   chan struct{}
	errMu  sync.Mutex
	err    error
}

func newPeerStream(stream pb.EtcdRaft_SendStreamClient, cancel context.CancelFunc, gate context.Context) *peerStream {
	peer := &peerStream{
		stream: stream,
		cancel: cancel,
		gate:   gate,
		done:   make(chan struct{}),
	}
	go peer.watchTerminal()
	return peer
}

func (s *peerStream) watchTerminal() {
	var ack pb.EtcdRaftAck
	err := s.stream.RecvMsg(&ack)
	if err == nil {
		err = errPeerStreamClosed
	}
	s.errMu.Lock()
	s.err = err
	s.errMu.Unlock()
	close(s.done)
}

func (s *peerStream) terminalErr() error {
	select {
	case <-s.done:
	default:
		return nil
	}
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.err
}

func (s *peerStream) disabledErr() error {
	if s != nil && s.gate != nil && s.gate.Err() != nil {
		return errors.WithStack(sendStreamDisabledError())
	}
	return nil
}

type GRPCTransport struct {
	pb.UnimplementedEtcdRaftServer

	mu                      sync.RWMutex
	closed                  bool
	closeResult             *transportCloseResult
	ownerDone               <-chan struct{}
	syncSnapshotReceiver    *Engine
	plaintextSnapshotOwner  *Engine
	snapshotHandlers        map[*receivedSnapshotHandler]struct{}
	lifecycleCtx            context.Context
	lifecycleCancel         context.CancelFunc
	peers                   map[uint64]Peer
	clients                 map[string]pb.EtcdRaftClient
	peerSession             *peerSessionTransport
	peerSessionConfigFrozen bool
	peerGeneration          uint64
	verifiedRoutes          map[uint64]verifiedPeerRoute
	peerDialGates           map[string]chan struct{}
	conns                   map[string]*grpc.ClientConn
	streams                 map[string]*peerStream
	streamSupported         map[string]bool
	streamUnsupported       map[string]bool
	streamUnsupportedAt     map[string]time.Time
	streamOpenedBefore      map[string]struct{}
	sendStreamDisabled      bool
	sendStreamCtx           context.Context
	sendStreamCancel        context.CancelFunc
	handler                 MessageHandler
	snapshotPreflight       func(context.Context, raftpb.Message) error
	snapshotAppliedIndex    func() uint64
	handleObsoleteSnapshot  func(context.Context, raftpb.Message, [32]byte) error
	requireSnapshotRoutes   bool
	snapshotRouteCapability snapshotRouteCapability
	startupIngressBlocked   bool
	redisFenceGCObserver    func(*pb.EtcdRaftRedisFenceGCProbe) bool
	snapshotChunkSize       int
	spoolDir                string
	fsmSnapDir              string
	prepareFSMWrite         func(index uint64) error
	protectFSMWrite         func(index uint64) bool
	unprotectFSMWrite       func(index uint64)
	// readFSMPayload is the fallback bridge callback that materialises the full
	// FSM payload into memory. Used only when openFSMPayload is not set.
	readFSMPayload func(index uint64) ([]byte, error)
	// openFSMPayload is the preferred bridge callback that opens the .fsm file
	// for streaming without allocating a large buffer.
	openFSMPayload func(index uint64) (io.ReadCloser, error)
	dialGroup      singleflight.Group
	// bridgeSem limits concurrent bridge-mode snapshot materializations so
	// that aggregate in-memory allocation stays bounded even when multiple
	// dispatch workers run simultaneously.
	bridgeSem           chan struct{}
	snapshotSendSem     chan struct{}
	snapshotReceiveSem  chan struct{}
	snapshotHeaderSlots chan struct{}

	sendStreamOpenCount      atomic.Uint64
	sendStreamReconnectCount atomic.Uint64
	sendStreamMessageCount   atomic.Uint64
	snapshotStreamSendCount  atomic.Uint64
	snapshotPayloadByteCount atomic.Uint64
}

func NewGRPCTransport(peers []Peer) *GRPCTransport {
	peerMap := make(map[uint64]Peer, len(peers))
	for _, peer := range peers {
		if peer.NodeID == 0 {
			peer.NodeID = DeriveNodeID(peer.ID)
		}
		if peer.ID == "" {
			peer.ID = peer.Address
		}
		if peer.NodeID == 0 || peer.Address == "" {
			continue
		}
		peerMap[peer.NodeID] = peer
	}
	sendStreamCtx, sendStreamCancel := context.WithCancel(context.Background())
	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	sendStreamDisabled := !sendStreamEnabledFromEnv()
	if sendStreamDisabled {
		sendStreamCancel()
	}
	return &GRPCTransport{
		lifecycleCtx:        lifecycleCtx,
		lifecycleCancel:     lifecycleCancel,
		peers:               peerMap,
		clients:             make(map[string]pb.EtcdRaftClient),
		conns:               make(map[string]*grpc.ClientConn),
		streams:             make(map[string]*peerStream),
		streamSupported:     make(map[string]bool),
		streamUnsupported:   make(map[string]bool),
		streamUnsupportedAt: make(map[string]time.Time),
		streamOpenedBefore:  make(map[string]struct{}),
		sendStreamDisabled:  sendStreamDisabled,
		sendStreamCtx:       sendStreamCtx,
		sendStreamCancel:    sendStreamCancel,
		snapshotChunkSize:   defaultSnapshotChunkSize,
		bridgeSem:           make(chan struct{}, defaultBridgeMaterializeLimit),
		snapshotSendSem:     make(chan struct{}, 1),
		snapshotReceiveSem:  make(chan struct{}, 1),
	}
}

// Stats returns a point-in-time copy of the transport's monotonic streaming
// counters. It is safe to call concurrently with dispatch.
func (t *GRPCTransport) Stats() TransportStats {
	if t == nil {
		return TransportStats{}
	}
	return TransportStats{
		SendStreamOpens:      t.sendStreamOpenCount.Load(),
		SendStreamReconnects: t.sendStreamReconnectCount.Load(),
		SendStreamMessages:   t.sendStreamMessageCount.Load(),
		SnapshotStreamSends:  t.snapshotStreamSendCount.Load(),
		SnapshotPayloadBytes: t.snapshotPayloadByteCount.Load(),
	}
}

func (t *GRPCTransport) recordSnapshotStreamSend(payloadBytes uint64) {
	t.snapshotStreamSendCount.Add(1)
	t.snapshotPayloadByteCount.Add(payloadBytes)
}

func snapshotPayloadByteCount(size int64) uint64 {
	if size <= 0 {
		return 0
	}
	return uint64(size) //nolint:gosec // size is explicitly checked non-negative above.
}

func sendStreamEnabledFromEnv() bool {
	raw := strings.TrimSpace(os.Getenv(sendStreamEnabledEnvVar))
	if raw == "" {
		return true
	}
	enabled, err := strconv.ParseBool(raw)
	if err != nil {
		slog.Warn("invalid ELASTICKV_RAFT_SEND_STREAM; using default", "value", raw, "default", true)
		return true
	}
	return enabled
}

func (t *GRPCTransport) Register(server grpc.ServiceRegistrar) {
	if t == nil || server == nil {
		return
	}
	pb.RegisterEtcdRaftServer(server, t)
}

func (t *GRPCTransport) SetHandler(handler MessageHandler) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.handler = handler
}

// SetSnapshotPreflight verifies signed snapshot metadata before the receive
// slot or spool is allocated. The ordinary handler rechecks the full payload.
func (t *GRPCTransport) SetSnapshotPreflight(preflight func(context.Context, raftpb.Message) error) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.snapshotPreflight = preflight
	t.mu.Unlock()
}

func (t *GRPCTransport) SetSpoolDir(dir string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.spoolDir = dir
}

func (t *GRPCTransport) SetFSMSnapDir(dir string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.fsmSnapDir = dir
}

func (t *GRPCTransport) SetFSMSnapshotPrepare(fn func(index uint64) error) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.prepareFSMWrite = fn
}

func (t *GRPCTransport) SetFSMSnapshotProtection(protectFn func(index uint64) bool, unprotectFn func(index uint64)) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.protectFSMWrite = protectFn
	t.unprotectFSMWrite = unprotectFn
}

func (t *GRPCTransport) SetFSMPayloadReader(fn func(index uint64) ([]byte, error)) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.readFSMPayload = fn
}

// SetFSMPayloadOpener registers the callback used by the bridge mode to stream
// FSM snapshot payloads directly from disk without materialising the full
// payload in memory.
func (t *GRPCTransport) SetFSMPayloadOpener(fn func(index uint64) (io.ReadCloser, error)) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.openFSMPayload = fn
}

// SetSendStreamEnabled toggles outbound regular Raft message streaming.
// Disabling it closes cached streams so later dispatches use unary Send.
func (t *GRPCTransport) SetSendStreamEnabled(enabled bool) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if enabled {
		if !t.sendStreamDisabled {
			return
		}
		t.sendStreamCtx, t.sendStreamCancel = context.WithCancel(context.Background())
		t.sendStreamDisabled = false
		return
	}
	if !t.sendStreamDisabled && t.sendStreamCancel != nil {
		t.sendStreamCancel()
	}
	t.sendStreamDisabled = true
	for address := range t.streams {
		t.closePeerStreamLocked(address)
	}
}

// Called before workers start, before any outbound delivery. The selected WAL may
// have superseded the inventory used to configure the listener.
func (t *GRPCTransport) bindRoster(peers map[uint64]Peer) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.peerSession != nil && len(peers) > 0 {
		if err := validateSessionPeerNodes(peers, t.peerSession.nodes); err != nil {
			return err
		}
	}
	for id, old := range t.peers {
		if peer, ok := peers[id]; !ok || peer.Address != old.Address {
			t.closePeerConnLocked(old.Address)
		}
	}
	t.peers = make(map[uint64]Peer, len(peers))
	maps.Copy(t.peers, peers)
	t.peerGeneration++
	return nil
}

func (t *GRPCTransport) UpsertPeer(peer Peer) {
	t.upsertCommittedPeer(peer, 0)
}

// replaceStartupPeers runs with ingress blocked and before dispatch starts.
func (t *GRPCTransport) replaceStartupPeers(peers []Peer) {
	t.mu.Lock()
	defer t.mu.Unlock()
	recovered := make(map[uint64]Peer, len(peers))
	for _, peer := range peers {
		if peer.Address != "" {
			recovered[peer.NodeID] = peer
		}
	}
	for id := range t.peers {
		if previous := t.routeLocked(id); recovered[id].Address != previous.Address {
			t.closePeerConnLocked(previous.Address)
		}
	}
	t.peers = recovered
	clear(t.verifiedRoutes)
	t.peerGeneration++
}

func (t *GRPCTransport) RemovePeer(nodeID uint64) {
	if t == nil || nodeID == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	before := t.routeLocked(nodeID)
	delete(t.peers, nodeID)
	delete(t.verifiedRoutes, nodeID)
	t.finishRouteChangeLocked(before, Peer{})
}

func (t *GRPCTransport) Close() error {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	previous := t.closeResult
	if previous != nil && t.peerSession != nil {
		t.mu.Unlock()
		<-previous.done
		return previous.err
	}
	result := &transportCloseResult{done: make(chan struct{})}
	t.closeResult = result
	if previous != nil {
		// Plaintext can redial during teardown. Reserve this caller's turn,
		// then detach the current cache once its predecessor has finished.
		t.mu.Unlock()
		<-previous.done
		result.err = previous.err
		t.mu.Lock()
	}
	t.closed = true
	t.snapshotRouteCapability = snapshotRouteCapability{}
	handlers := make([]*receivedSnapshotHandler, 0, len(t.snapshotHandlers))
	for handler := range t.snapshotHandlers {
		handlers = append(handlers, handler)
	}
	streams, conns, cancel := t.streams, t.conns, t.lifecycleCancel
	t.streams = make(map[string]*peerStream)
	t.conns = make(map[string]*grpc.ClientConn)
	t.clients = make(map[string]pb.EtcdRaftClient)
	t.mu.Unlock()
	result.err = errors.CombineErrors(result.err, closeDetachedTransport(handlers, streams, conns, cancel))
	t.mu.Lock()
	close(result.done)
	if t.peerSession == nil && t.closeResult == result {
		t.closeResult = nil
	}
	t.mu.Unlock()
	return result.err
}

func closeDetachedTransport(handlers []*receivedSnapshotHandler, streams map[string]*peerStream, conns map[string]*grpc.ClientConn, cancel context.CancelFunc) error {
	if cancel != nil {
		cancel()
	}
	for _, h := range handlers {
		h.abort()
	}
	for _, stream := range streams {
		stream.cancel()
	}
	var err error
	for _, conn := range conns {
		err = errors.CombineErrors(err, errors.WithStack(conn.Close()))
	}
	for _, h := range handlers {
		<-h.done
	}
	return errors.WithStack(err)
}

func (t *GRPCTransport) closePeerConnLocked(address string) {
	if address == "" {
		return
	}
	t.closePeerStreamLocked(address)
	delete(t.streamSupported, address)
	delete(t.streamUnsupported, address)
	delete(t.streamUnsupportedAt, address)
	conn, ok := t.conns[address]
	if !ok {
		delete(t.clients, address)
		return
	}
	delete(t.conns, address)
	delete(t.clients, address)
	if err := conn.Close(); err != nil {
		slog.Warn("failed to close etcd raft peer connection", "address", address, "error", err)
	}
}

func (t *GRPCTransport) closePeerStream(address string, expected *peerStream) {
	if address == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	stream, ok := t.streams[address]
	if !ok || (expected != nil && stream != expected) {
		return
	}
	t.closePeerStreamLocked(address)
}

func (t *GRPCTransport) closePeerStreamLocked(address string) {
	stream, ok := t.streams[address]
	if !ok {
		return
	}
	delete(t.streams, address)
	stream.cancel()
}

func (t *GRPCTransport) Dispatch(ctx context.Context, msg raftpb.Message) error {
	if t == nil {
		return nil
	}
	if isSnapshotMsg(msg) {
		return t.dispatchSnapshot(ctx, msg)
	}
	return t.dispatchRegular(ctx, msg)
}

func isSnapshotMsg(msg raftpb.Message) bool {
	return msg.GetType() == raftpb.MsgSnap || (msg.Snapshot != nil && len(msg.Snapshot.Data) > 0)
}

func (t *GRPCTransport) dispatchSnapshot(ctx context.Context, msg raftpb.Message) error {
	ctx, cancel := transportContext(ctx, defaultSnapshotDispatchTimeout)
	defer cancel()
	if !t.tryAcquireSnapshotSend() {
		return errors.WithStack(errors.Mark(status.Error(codes.ResourceExhausted, errSnapshotDispatchBusy.Error()), errSnapshotDispatchBusy))
	}
	defer t.releaseSnapshotSend()

	// Prefer streaming when the snapshot holds a token and an opener is wired.
	// This avoids materialising the full FSM payload in memory on the sender.
	if msg.Snapshot != nil && isSnapshotToken(msg.Snapshot.Data) {
		t.mu.RLock()
		openFn := t.openFSMPayload
		t.mu.RUnlock()
		if openFn != nil {
			tok, err := decodeSnapshotToken(msg.Snapshot.Data)
			if err != nil {
				return errors.WithStack(err)
			}
			return t.streamFSMSnapshot(ctx, msg, tok.Index, openFn)
		}
	}

	// Fallback: materialise the payload (no opener wired, or non-token snapshot).
	patched, err := t.applyBridgeMode(ctx, msg)
	if err != nil {
		return err
	}
	return t.sendSnapshot(ctx, patched)
}

func (t *GRPCTransport) tryAcquireSnapshotSend() bool {
	if t == nil || t.snapshotSendSem == nil {
		return true
	}
	select {
	case t.snapshotSendSem <- struct{}{}:
		return true
	default:
		return false
	}
}

func (t *GRPCTransport) releaseSnapshotSend() {
	if t == nil || t.snapshotSendSem == nil {
		return
	}
	select {
	case <-t.snapshotSendSem:
	default:
	}
}

// streamFSMSnapshot streams the .fsm payload file directly to the peer using
// chunked gRPC without loading the full content into memory.
func (t *GRPCTransport) streamFSMSnapshot(ctx context.Context, msg raftpb.Message, index uint64, openFn func(uint64) (io.ReadCloser, error)) error {
	rc, err := openFn(index)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := rc.Close(); closeErr != nil {
			slog.Warn("failed to close FSM snapshot reader", "index", index, "error", closeErr)
		}
	}()

	header, err := snapshotMessageHeader(msg)
	if err != nil {
		return err
	}
	client, err := t.clientForContext(ctx, msg.GetTo())
	if err != nil {
		return err
	}
	stream, err := t.openSnapshotStream(ctx, client)
	if err != nil {
		return errors.WithStack(err)
	}
	// Count payload bytes so a sender-side total can be correlated against the
	// receiver-side total when a follower fails to restore. A mismatch points
	// at transport truncation; a match points at a format/parsing issue.
	counter := &countingReadCloser{inner: rc}
	if err := sendSnapshotReaderChunks(stream, header, limitSnapshotReader(ctx, counter), t.chunkSize()); err != nil &&
		!errors.Is(err, io.EOF) {
		return err
	}
	if _, err := stream.CloseAndRecv(); err != nil {
		return errors.WithStack(err)
	}
	t.recordSnapshotStreamSend(snapshotPayloadByteCount(counter.n))
	slog.Info("etcd raft snapshot stream sent",
		"index", index,
		"to", msg.GetTo(),
		"payload_bytes", counter.n,
	)
	return nil
}

type countingReadCloser struct {
	inner io.ReadCloser
	n     int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.inner.Read(p)
	c.n += int64(n)
	return n, err //nolint:wrapcheck // preserve io.EOF sentinel identity for callers
}

func (c *countingReadCloser) Close() error {
	return c.inner.Close() //nolint:wrapcheck // caller expects the underlying close error verbatim
}

// applyBridgeMode implements the Phase 1 bridge: when MemoryStorage holds a
// token, the .fsm file is read back into []byte so all receivers (including
// legacy nodes that predate Phase 2) get a standard full-payload MsgSnap.
// This allocation is transient — freed after the send — and only occurs when
// a slow follower needs a snapshot, not on every periodic creation.
//
// bridgeSem caps the number of concurrent materializations so that aggregate
// in-memory allocation stays bounded across all dispatch workers.
func (t *GRPCTransport) applyBridgeMode(ctx context.Context, msg raftpb.Message) (raftpb.Message, error) {
	if msg.Snapshot == nil || !isSnapshotToken(msg.Snapshot.Data) {
		return msg, nil
	}
	t.mu.RLock()
	readFn := t.readFSMPayload
	t.mu.RUnlock()
	if readFn == nil {
		return msg, nil
	}

	tok, err := decodeSnapshotToken(msg.Snapshot.Data)
	if err != nil {
		return msg, errors.WithStack(err)
	}

	// Acquire the bridge semaphore before allocating the payload buffer.
	// Block until a slot is available or the dispatch context is cancelled.
	select {
	case t.bridgeSem <- struct{}{}:
		defer func() { <-t.bridgeSem }()
	case <-ctx.Done():
		return msg, errors.WithStack(ctx.Err())
	}

	payload, err := readFn(tok.Index)
	if err != nil {
		return msg, errors.WithStack(err)
	}

	snapCopy := *msg.Snapshot
	snapCopy.Data = payload
	msg.Snapshot = &snapCopy
	return msg, nil
}

func (t *GRPCTransport) dispatchRegular(ctx context.Context, msg raftpb.Message) error {
	ctx, cancel := transportContext(ctx, defaultDispatchTimeout)
	defer cancel()

	raw, err := proto.Marshal(&msg)
	if err != nil {
		return errors.WithStack(err)
	}
	peer, err := t.peerFor(msg.GetTo())
	if err != nil {
		return err
	}
	client, err := t.clientForPeerContext(ctx, peer)
	if err != nil {
		return err
	}
	req := &pb.EtcdRaftMessage{Message: raw}
	if isPriorityMsg(msg.GetType()) || !t.sendStreamEnabledNow() || !t.allowPeerStreamProbe(peer.Address, time.Now()) {
		err := t.dispatchRegularUnary(ctx, client, req)
		t.closePeerConnOnRetryableDialError(peer.Address, err)
		return err
	}
	err = t.dispatchRegularStream(ctx, peer.Address, client, req)
	if err == nil {
		return nil
	}
	if grpcStatusCode(err) == codes.Unimplemented {
		t.markPeerStreamUnsupported(peer.Address)
		err := t.dispatchRegularUnary(ctx, client, req)
		t.closePeerConnOnRetryableDialError(peer.Address, err)
		return err
	}
	if isSendStreamDisabled(err) {
		err := t.dispatchRegularUnary(ctx, client, req)
		t.closePeerConnOnRetryableDialError(peer.Address, err)
		return err
	}
	t.closePeerConnOnRetryableDialError(peer.Address, err)
	return errors.WithStack(err)
}

func (t *GRPCTransport) dispatchRegularUnary(ctx context.Context, client pb.EtcdRaftClient, req *pb.EtcdRaftMessage) error {
	_, err := client.Send(ctx, req)
	return errors.WithStack(err)
}

// The election reply's verified address is scoped to this RPC. Do not
// install it in the transport roster or retain a connection to it.
func (t *GRPCTransport) dispatchElectionReply(ctx context.Context, msg raftpb.Message, address string) error {
	ctx, cancel := transportContext(ctx, defaultDispatchTimeout)
	defer cancel()
	peer, err := t.peerFor(msg.GetTo())
	if err != nil {
		return err
	}
	peer.Address = address
	raw, err := proto.Marshal(&msg)
	if err != nil {
		return errors.WithStack(err)
	}
	conn, client, err := t.dialPeerClient(peer)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	return t.dispatchRegularUnary(ctx, client, &pb.EtcdRaftMessage{Message: raw})
}

func (t *GRPCTransport) closePeerConnOnRetryableDialError(address string, err error) {
	if grpcStatusCode(err) != codes.Unavailable {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closePeerConnLocked(address)
}

func (t *GRPCTransport) dispatchRegularStream(ctx context.Context, address string, client pb.EtcdRaftClient, req *pb.EtcdRaftMessage) error {
	stream, err := t.streamFor(ctx, address, client)
	if err != nil {
		return err
	}
	stopCancel := context.AfterFunc(ctx, func() {
		t.closePeerStream(address, stream)
	})
	defer stopCancel()

	stream.mu.Lock()
	if err := stream.terminalErr(); err != nil {
		stream.mu.Unlock()
		t.closePeerStream(address, stream)
		if disabledErr := stream.disabledErr(); disabledErr != nil {
			return disabledErr
		}
		return errors.WithStack(err)
	}
	err = stream.stream.Send(req)
	if err == nil {
		t.sendStreamMessageCount.Add(1)
		err = stream.terminalErr()
	}
	stream.mu.Unlock()
	if err == nil && ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		t.closePeerStream(address, stream)
		if disabledErr := stream.disabledErr(); disabledErr != nil {
			return disabledErr
		}
		return errors.WithStack(err)
	}
	return nil
}

func (t *GRPCTransport) streamFor(ctx context.Context, address string, client pb.EtcdRaftClient) (*peerStream, error) {
	if _, protected := client.(*sessionRaftClient); protected {
		owned, release, err := t.protectedDialContext(ctx, "stream:"+address)
		if err != nil {
			return nil, err
		}
		defer release()
		if err := owned.Err(); err != nil {
			return nil, errors.WithStack(err)
		}
		return t.openPeerStream(owned, address, client)
	}
	stream, err := t.cachedStream(address)
	if err != nil || stream != nil {
		return stream, err
	}
	if !t.allowPeerStreamProbe(address, time.Now()) {
		return nil, errors.WithStack(status.Error(codes.Unimplemented, "etcd raft SendStream is not supported by peer"))
	}

	value, err, _ := t.dialGroup.Do("stream:"+address, func() (any, error) {
		return t.openPeerStream(ctx, address, client)
	})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	stream, ok := value.(*peerStream)
	if !ok {
		return nil, errors.New("etcd raft transport stream group returned unexpected stream type")
	}
	return stream, nil
}

func (t *GRPCTransport) cachedStream(address string) (*peerStream, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.sendStreamDisabled {
		return nil, errors.WithStack(sendStreamDisabledError())
	}
	stream, ok := t.streams[address]
	if ok {
		return stream, nil
	}
	return nil, nil
}

func (t *GRPCTransport) openPeerStream(ctx context.Context, address string, client pb.EtcdRaftClient) (*peerStream, error) {
	stream, err := t.cachedStream(address)
	if err != nil || stream != nil {
		return stream, err
	}
	if !t.allowPeerStreamProbe(address, time.Now()) {
		return nil, errors.WithStack(status.Error(codes.Unimplemented, "etcd raft SendStream is not supported by peer"))
	}
	if err := t.probeSendStream(ctx, address, client); err != nil {
		return nil, err
	}

	streamCtx, cancel, gateCtx, err := t.sendStreamContext(context.Background())
	if err != nil {
		return nil, err
	}
	sendStream, err := openCallerBoundStream(ctx, streamCtx, cancel, client)
	if err != nil {
		cancel()
		return nil, wrapSendStreamContextErr(err, gateCtx)
	}
	opened := newPeerStream(sendStream, cancel, gateCtx)

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.sendStreamDisabled {
		cancel()
		return nil, errors.WithStack(sendStreamDisabledError())
	}
	if existing, ok := t.streams[address]; ok {
		cancel()
		return existing, nil
	}
	t.streams[address] = opened
	if _, reopened := t.streamOpenedBefore[address]; reopened {
		t.sendStreamReconnectCount.Add(1)
	} else {
		t.streamOpenedBefore[address] = struct{}{}
	}
	t.sendStreamOpenCount.Add(1)
	go func() {
		<-opened.done
		t.closePeerStream(address, opened)
	}()
	return opened, nil
}

func openCallerBoundStream(ctx, streamCtx context.Context, cancel context.CancelFunc, client pb.EtcdRaftClient) (pb.EtcdRaft_SendStreamClient, error) {
	// Stream creation can block on HTTP/2 quota. Bind cancellation until it
	// returns, then detach the cached stream from this dispatch's lifetime.
	setupCanceled := make(chan struct{})
	stopSetupCancel := context.AfterFunc(ctx, func() {
		cancel()
		close(setupCanceled)
	})
	stream, err := client.SendStream(streamCtx)
	if !stopSetupCancel() {
		<-setupCanceled
	}
	if ctx.Err() != nil {
		cancel()
		return nil, errors.WithStack(ctx.Err())
	}
	return stream, errors.WithStack(err)
}

func (t *GRPCTransport) probeSendStream(ctx context.Context, address string, client pb.EtcdRaftClient) error {
	// A session-bound stream cannot acknowledge an empty request. Its first
	// actual Raft message tests support; Unimplemented still uses this client.
	if _, protected := client.(*sessionRaftClient); protected {
		return nil
	}
	probeCtx, cancel, gateCtx, err := t.sendStreamContext(ctx)
	if err != nil {
		return err
	}
	defer cancel()
	t.mu.RLock()
	supported := t.streamSupported[address]
	t.mu.RUnlock()
	if supported {
		return nil
	}
	if !t.allowPeerStreamProbe(address, time.Now()) {
		return errors.WithStack(status.Error(codes.Unimplemented, "etcd raft SendStream is not supported by peer"))
	}

	stream, err := client.SendStream(probeCtx)
	if err != nil {
		if grpcStatusCode(err) == codes.Unimplemented {
			t.markPeerStreamUnsupported(address)
		}
		return wrapSendStreamContextErr(err, gateCtx)
	}
	if _, err := stream.CloseAndRecv(); err != nil {
		if grpcStatusCode(err) == codes.Unimplemented {
			t.markPeerStreamUnsupported(address)
		}
		return wrapSendStreamContextErr(err, gateCtx)
	}
	t.markPeerStreamSupported(address)
	return nil
}

func (t *GRPCTransport) peerStreamUnsupported(address string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.streamUnsupported[address]
}

func (t *GRPCTransport) sendStreamEnabledNow() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return !t.sendStreamDisabled
}

func (t *GRPCTransport) sendStreamContext(parent context.Context) (context.Context, context.CancelFunc, context.Context, error) {
	t.mu.RLock()
	if t.sendStreamDisabled {
		t.mu.RUnlock()
		return nil, nil, nil, errors.WithStack(sendStreamDisabledError())
	}
	gateCtx := t.sendStreamCtx
	t.mu.RUnlock()
	if gateCtx == nil {
		gateCtx = context.Background()
	}

	ctx, cancel := context.WithCancel(gateCtx)
	if parent == nil {
		return ctx, cancel, gateCtx, nil
	}
	stopParentCancel := context.AfterFunc(parent, cancel)
	return ctx, func() {
		stopParentCancel()
		cancel()
	}, gateCtx, nil
}

func wrapSendStreamContextErr(err error, gateCtx context.Context) error {
	if err == nil {
		return nil
	}
	if gateCtx != nil && gateCtx.Err() != nil {
		return errors.WithStack(sendStreamDisabledError())
	}
	return errors.WithStack(err)
}

func sendStreamDisabledError() error {
	return errors.WithStack(errors.Mark(status.Error(codes.Unavailable, errSendStreamDisabled.Error()), errSendStreamDisabled))
}

func isSendStreamDisabled(err error) bool {
	return errors.Is(err, errSendStreamDisabled)
}

func (t *GRPCTransport) allowPeerStreamProbe(address string, now time.Time) bool {
	t.mu.RLock()
	unsupported := t.streamUnsupported[address]
	markedAt := t.streamUnsupportedAt[address]
	t.mu.RUnlock()
	if !unsupported {
		return true
	}
	if markedAt.IsZero() || now.Before(markedAt.Add(defaultSendStreamReprobeInterval)) {
		return false
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	currentMarkedAt := t.streamUnsupportedAt[address]
	if !t.streamUnsupported[address] {
		return true
	}
	if currentMarkedAt.IsZero() || now.Before(currentMarkedAt.Add(defaultSendStreamReprobeInterval)) {
		return false
	}
	delete(t.streamUnsupported, address)
	delete(t.streamUnsupportedAt, address)
	return true
}

func (t *GRPCTransport) markPeerStreamSupported(address string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.streamSupported[address] = true
	delete(t.streamUnsupported, address)
	delete(t.streamUnsupportedAt, address)
}

func (t *GRPCTransport) markPeerStreamUnsupported(address string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.streamUnsupported[address] = true
	t.streamUnsupportedAt[address] = time.Now()
	delete(t.streamSupported, address)
	t.closePeerStreamLocked(address)
}

func (t *GRPCTransport) DispatchSnapshotSpool(ctx context.Context, msg raftpb.Message, spool *snapshotSpool) error {
	if t == nil {
		return nil
	}
	if spool == nil {
		return t.Dispatch(ctx, msg)
	}
	ctx, cancel := transportContext(ctx, defaultSnapshotDispatchTimeout)
	defer cancel()
	if !t.tryAcquireSnapshotSend() {
		return errors.WithStack(errors.Mark(status.Error(codes.ResourceExhausted, errSnapshotDispatchBusy.Error()), errSnapshotDispatchBusy))
	}
	defer t.releaseSnapshotSend()
	return t.sendSnapshotSpool(ctx, msg, spool)
}

func (t *GRPCTransport) SendSnapshot(stream pb.EtcdRaft_SendSnapshotServer) error {
	return t.receiveSnapshotRPC(stream, false)
}

func (t *GRPCTransport) SendSnapshotWithRoutes(stream pb.EtcdRaft_SendSnapshotWithRoutesServer) error {
	return t.receiveSnapshotRPC(stream, true)
}

func (t *GRPCTransport) receiveSnapshotRPC(stream pb.EtcdRaft_SendSnapshotServer, withRoutes bool) error {
	if err := t.checkSnapshotIngress(withRoutes); err != nil {
		return err
	}
	receive, handler, err := t.beginSnapshotReceive(stream.Context())
	if err != nil {
		return err
	}
	header, pin, err := t.awaitSnapshotHeader(stream, &receive, handler)
	if err != nil {
		return err
	}
	deliver := func() error {
		return t.deliverSnapshotPayload(stream, &receive, header, pin, withRoutes)
	}
	if receive.engine == nil {
		return t.deliverPlaintextSnapshot(stream, handler, deliver)
	}
	defer t.finishSnapshotDelivery(handler)
	if err := deliver(); err != nil {
		return err
	}
	return errors.WithStack(stream.SendAndClose(&pb.EtcdRaftAck{}))
}

func (t *GRPCTransport) setObsoleteSnapshotHandler(appliedIndex func() uint64, handler func(context.Context, raftpb.Message, [32]byte) error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.snapshotAppliedIndex, t.handleObsoleteSnapshot = appliedIndex, handler
}

func (t *GRPCTransport) isAppliedSnapshot(msg raftpb.Message) bool {
	t.mu.RLock()
	applied := t.snapshotAppliedIndex
	t.mu.RUnlock()
	index := snapshotIndex(msg.GetSnapshot())
	return applied != nil && index != 0 && index <= applied()
}

// A retry still needs a native append acknowledgment. Authenticate every
// byte without opening, replacing, or pinning the already installed FSM file.
func (t *GRPCTransport) receiveAppliedSnapshot(stream pb.EtcdRaft_SendSnapshotServer, msg raftpb.Message, first *pb.EtcdRaftSnapshotChunk) error {
	hash := sha256.New()
	for {
		chunk, err := nextSnapshotChunk(stream, &first)
		if err != nil {
			return err
		}
		if len(chunk.Metadata) != 0 {
			return errors.WithStack(errSnapshotMetadataDuplicate)
		}
		if err := writeSnapshotChunkPayload(hash, chunk); err != nil {
			return err
		}
		if chunk.Final {
			break
		}
	}
	t.mu.RLock()
	handle := t.handleObsoleteSnapshot
	t.mu.RUnlock()
	if handle == nil {
		return errors.WithStack(errTransportHandlerNil)
	}
	if err := handle(stream.Context(), msg, [32]byte(hash.Sum(nil))); err != nil {
		return err
	}
	return nil
}

func (t *GRPCTransport) checkSnapshotIngress(withRoutes bool) error {
	if err := t.checkStartupIngress(); err != nil {
		return err
	}
	if requireRoutes := t.snapshotRoutesRequired(); requireRoutes != withRoutes {
		if requireRoutes {
			return errors.WithStack(status.Error(codes.FailedPrecondition, "upgrade the sending peer to SendSnapshotWithRoutes for authenticated MVCC snapshots"))
		}
		return errors.WithStack(status.Error(codes.FailedPrecondition, "authenticated MVCC snapshot routes are disabled"))
	}
	return nil
}

func (t *GRPCTransport) deliverSnapshotPayload(stream pb.EtcdRaft_SendSnapshotServer, receive *snapshotReceive,
	header snapshotHeader, published plaintextSnapshotPin, withRoutes bool,
) error {
	if receive.engine != nil {
		defer receive.discard()
	}
	defer published.closeFile()
	if withRoutes && t.isAppliedSnapshot(header.metadata) {
		return t.receiveAppliedSnapshot(stream, header.metadata, header.first)
	}
	msg, err := receive.readPinned(stream, &published, header.metadata, header.first)
	if withRoutes && errors.Is(err, errReceivedFSMSnapshotUnprotected) && t.isAppliedSnapshot(header.metadata) {
		return t.receiveAppliedSnapshot(stream, header.metadata, header.first)
	}
	if err != nil {
		return err
	}
	ctx := stream.Context()
	if receive.lease != nil {
		ctx = context.WithValue(ctx, receivedSnapshotContextKey{}, receive)
	}
	if err := t.handle(ctx, msg); err != nil {
		published.removeOrphanedFSMSnapshot(receive, msg)
		return err
	}
	return nil
}

func (p *plaintextSnapshotPin) closeFile() {
	if p.file != nil {
		_ = p.file.Close()
	}
}

func (r *snapshotReceive) preflightSnapshotStream(ctx context.Context, stream pb.EtcdRaft_SendSnapshotServer) (raftpb.Message,
	*pb.EtcdRaftSnapshotChunk, error,
) {
	metadata, firstPayloadChunk, err := receiveSnapshotMetadata(ctx, stream)
	if err != nil {
		return raftpb.Message{}, nil, err
	}
	if r.preflight != nil {
		if err := ctx.Err(); err != nil {
			return raftpb.Message{}, nil, errors.WithStack(err)
		}
		if err := r.preflight(ctx, metadata); err != nil {
			return raftpb.Message{}, nil, err
		}
	}
	return metadata, firstPayloadChunk, nil
}

func (t *GRPCTransport) SendStream(stream pb.EtcdRaft_SendStreamServer) error {
	if err := t.checkStartupIngress(); err != nil {
		return err
	}
	for {
		req, err := stream.Recv()
		switch {
		case errors.Is(err, io.EOF):
			return errors.WithStack(stream.SendAndClose(&pb.EtcdRaftAck{}))
		case err != nil:
			return errors.WithStack(err)
		case req == nil:
			continue
		}
		if err := t.handleRaftRequest(stream.Context(), req); err != nil {
			return err
		}
	}
}

// Hold the spool inode open across delivery. A checkpoint can replace the
// canonical name while the handler is running, even at the same Raft index.
func (pin *plaintextSnapshotPin) removeOrphanedFSMSnapshot(r *snapshotReceive, msg raftpb.Message) {
	if r.engine != nil || r.fsmSnapDir == "" || msg.GetSnapshot().GetMetadata().GetIndex() == 0 {
		return
	}
	tok, err := snapshotTokenForMetadata(msg.Snapshot)
	if err != nil {
		return
	}
	if r.unprotect != nil {
		defer r.unprotect(tok.Index)
	}
	if pin.file == nil {
		return
	}
	if err := pin.removeIfUnreferenced(fsmSnapPath(r.fsmSnapDir, tok.Index), tok.Index); err != nil {
		slog.Warn("plaintext snapshot cleanup failed", "index", tok.Index, "err", err)
	}

}

func (t *GRPCTransport) Send(ctx context.Context, req *pb.EtcdRaftMessage) (*pb.EtcdRaftAck, error) {
	if err := t.checkStartupIngress(); err != nil {
		return nil, err
	}
	if req == nil {
		return &pb.EtcdRaftAck{}, nil
	}
	if err := t.handleRaftRequest(ctx, req); err != nil {
		return nil, err
	}
	return &pb.EtcdRaftAck{}, nil
}

func (t *GRPCTransport) setStartupIngressBlocked(blocked bool) {
	t.mu.Lock()
	t.startupIngressBlocked = blocked
	if blocked {
		t.snapshotRouteCapability = snapshotRouteCapability{}
	}
	t.mu.Unlock()
}

func (t *GRPCTransport) setSnapshotRoutesRequired(required bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.requireSnapshotRoutes = required
}

func (t *GRPCTransport) snapshotRoutesRequired() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.requireSnapshotRoutes
}

func (t *GRPCTransport) checkStartupIngress() error {
	t.mu.RLock()
	blocked := t.startupIngressBlocked
	t.mu.RUnlock()
	if blocked {
		return errors.WithStack(status.Error(codes.Unavailable, "etcd raft local startup is incomplete"))
	}
	return nil
}

func (t *GRPCTransport) handleRaftRequest(ctx context.Context, req *pb.EtcdRaftMessage) error {
	var msg raftpb.Message
	if err := proto.Unmarshal(req.Message, &msg); err != nil {
		return errors.WithStack(err)
	}
	if isSnapshotMsg(msg) && t.snapshotRoutesRequired() {
		return errors.WithStack(status.Error(codes.FailedPrecondition, "authenticated MVCC snapshots require SendSnapshotWithRoutes"))
	}
	err := t.handle(ctx, msg)
	if msg.GetType() != raftpb.MsgHeartbeat || !stderrors.Is(err, errStepQueueFull) {
		return err
	}
	st, detailErr := status.New(codes.ResourceExhausted, err.Error()).WithDetails(&errdetails.ErrorInfo{
		Domain: raftTransportErrorDomain, Reason: heartbeatIngressFullReason,
	})
	if detailErr != nil {
		return err
	}
	return &heartbeatIngressError{error: err, status: st}
}

const (
	raftTransportErrorDomain   = "raft.elastickv.bootjp.me"
	heartbeatIngressFullReason = "HEARTBEAT_INGRESS_FULL"
)

// Keep the local cause for in-process callers. Only the status crosses gRPC.
type heartbeatIngressError struct {
	error
	status *status.Status
}

func (e *heartbeatIngressError) Unwrap() error              { return e.error }
func (e *heartbeatIngressError) GRPCStatus() *status.Status { return e.status }

func isHeartbeatIngressFull(err error) bool {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.ResourceExhausted {
		return false
	}
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok &&
			info.Domain == raftTransportErrorDomain && info.Reason == heartbeatIngressFullReason {
			return true
		}
	}
	return false
}

func (t *GRPCTransport) sendSnapshot(ctx context.Context, msg raftpb.Message) error {
	client, err := t.clientForContext(ctx, msg.GetTo())
	if err != nil {
		return err
	}

	header, payload, err := splitSnapshotMessage(msg)
	if err != nil {
		return err
	}

	stream, err := t.openSnapshotStream(ctx, client)
	if err != nil {
		return errors.WithStack(err)
	}

	if err := sendSnapshotReaderChunks(stream, header, limitSnapshotReader(ctx, bytes.NewReader(payload)), t.chunkSize()); err != nil &&
		!errors.Is(err, io.EOF) {
		return err
	}
	if _, err := stream.CloseAndRecv(); err != nil {
		return errors.WithStack(err)
	}
	t.recordSnapshotStreamSend(uint64(len(payload)))
	return nil
}

func (t *GRPCTransport) sendSnapshotSpool(ctx context.Context, msg raftpb.Message, spool *snapshotSpool) error {
	client, err := t.clientForContext(ctx, msg.GetTo())
	if err != nil {
		return err
	}
	header, err := snapshotMessageHeader(msg)
	if err != nil {
		return err
	}
	reader, err := spool.Reader()
	if err != nil {
		return err
	}

	stream, err := t.openSnapshotStream(ctx, client)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := sendSnapshotReaderChunks(stream, header, limitSnapshotReader(ctx, reader), t.chunkSize()); err != nil &&
		!errors.Is(err, io.EOF) {
		return err
	}
	if _, err := stream.CloseAndRecv(); err != nil {
		return errors.WithStack(err)
	}
	t.recordSnapshotStreamSend(snapshotPayloadByteCount(spool.size))
	return nil
}

func (t *GRPCTransport) openSnapshotStream(ctx context.Context, client pb.EtcdRaftClient) (pb.EtcdRaft_SendSnapshotClient, error) {
	// The old RPC can acknowledge a signed snapshot while ignoring its
	// roster. Only the new RPC proves the receiver understands the routes.
	open := client.SendSnapshot
	if t.snapshotRoutesRequired() {
		open = client.SendSnapshotWithRoutes
	}
	stream, err := open(ctx)
	return stream, errors.WithStack(err)
}

func (t *GRPCTransport) clientFor(to uint64) (pb.EtcdRaftClient, error) {
	return t.clientForContext(context.Background(), to)
}

func (t *GRPCTransport) clientForContext(ctx context.Context, to uint64) (pb.EtcdRaftClient, error) {
	peer, err := t.peerFor(to)
	if err != nil {
		return nil, err
	}
	return t.clientForPeerContext(ctx, peer)
}

func (t *GRPCTransport) clientForPeer(peer Peer) (pb.EtcdRaftClient, error) {
	return t.clientForPeerContext(context.Background(), peer)
}

func (t *GRPCTransport) clientForPeerContext(ctx context.Context, peer Peer) (pb.EtcdRaftClient, error) {
	t.mu.Lock()
	t.peerSessionConfigFrozen = true
	protected := t.peerSession != nil
	t.mu.Unlock()
	if protected {
		return t.protectedPeerClient(ctx, peer)
	}
	client, ok := t.cachedPeerClient(peer.Address)
	if ok {
		return client, nil
	}

	value, err, _ := t.dialGroup.Do(peer.Address, func() (any, error) {
		client, ok := t.cachedPeerClient(peer.Address)
		if ok {
			return client, nil
		}

		conn, client, err := t.dialPeerClient(peer)
		if err != nil {
			return nil, errors.WithStack(err)
		}

		t.mu.Lock()
		defer t.mu.Unlock()
		// Legacy engines reuse the registered transport across restarts.
		// Close drains their connections. Protected dials enforce shutdown separately.
		if err := ctx.Err(); err != nil {
			_ = conn.Close()
			return nil, errors.WithStack(err)
		}
		if existing, ok := t.clients[peer.Address]; ok {
			_ = conn.Close()
			return existing, nil
		}
		t.conns[peer.Address] = conn
		t.clients[peer.Address] = client
		return client, nil
	})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	client, ok = value.(pb.EtcdRaftClient)
	if !ok {
		return nil, errors.New("etcd raft transport dial returned unexpected client type")
	}
	return client, nil
}

func grpcStatusCode(err error) codes.Code {
	if err == nil {
		return codes.OK
	}
	return status.Code(err)
}

func limitSnapshotReader(ctx context.Context, reader io.Reader) io.Reader {
	return snapshotRateReader{src: reader, ctx: ctx, limit: rate.NewLimiter(snapshotBytesPerSecond, snapshotIOBurst)}
}

func (t *GRPCTransport) chunkSize() int {
	if t.snapshotChunkSize > 0 {
		return t.snapshotChunkSize
	}
	return defaultSnapshotChunkSize
}

func splitSnapshotMessage(msg raftpb.Message) ([]byte, []byte, error) {
	if msg.Snapshot == nil {
		return nil, nil, errors.WithStack(errSnapshotMessageNil)
	}
	header, err := snapshotMessageHeader(msg)
	if err != nil {
		return nil, nil, err
	}
	return header, msg.Snapshot.Data, nil
}

// Snapshot payloads are authenticated separately. Clone just the descriptor
// so marshaling cannot update protobuf size caches shared with the Raft owner.
func snapshotMetadataOnly(snapshot *raftpb.Snapshot) *raftpb.Snapshot {
	metadata := &raftpb.Snapshot{Metadata: proto.CloneOf(snapshot.GetMetadata())}
	metadata.ProtoReflect().SetUnknown(snapshot.ProtoReflect().GetUnknown())
	return metadata
}

func snapshotMessageHeader(msg raftpb.Message) ([]byte, error) {
	if msg.Snapshot == nil {
		return nil, errors.WithStack(errSnapshotMessageNil)
	}
	msg.Snapshot = snapshotMetadataOnly(msg.Snapshot)
	header, err := proto.Marshal(&msg)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return header, nil
}

// sendSnapshotChunk returns io.EOF unchanged when the receiver has already
// terminated the stream. That is gRPC's signal that the real status is waiting
// on the receive side, so callers must fall through to CloseAndRecv rather than
// return it -- a follower that rejected the snapshot should appear in the log
// as its actual reason, not as a bare EOF.
func sendSnapshotChunk(stream pb.EtcdRaft_SendSnapshotClient, chunk *pb.EtcdRaftSnapshotChunk) error {
	if err := stream.Send(chunk); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func sendSnapshotReaderChunks(stream pb.EtcdRaft_SendSnapshotClient, header []byte, reader io.Reader, chunkSize int) error {
	if chunkSize <= 0 {
		chunkSize = defaultSnapshotChunkSize
	}
	if err := sendSnapshotChunk(stream, &pb.EtcdRaftSnapshotChunk{Metadata: header}); err != nil {
		return err
	}
	buffered := bufio.NewReaderSize(reader, chunkSize)
	current, err := readSnapshotChunk(buffered, chunkSize)
	if err != nil {
		if errors.Is(err, io.EOF) {
			// The entire payload fit in one read (or reader was empty).
			// current may be nil for an empty reader, or the full payload for
			// a small snapshot. Include it so the receiver does not get an
			// empty snapshot.Data.
			return sendSnapshotChunk(stream, &pb.EtcdRaftSnapshotChunk{
				Chunk: current,
				Final: true,
			})
		}
		return errors.WithStack(err)
	}
	return streamReaderChunks(stream, nil, buffered, current, chunkSize)
}

// streamReaderChunks drains buffered starting from `current` (the first full
// chunk already read by the caller) and emits gRPC chunks. When the payload
// length is not a whole multiple of chunkSize the last readSnapshotChunk call
// returns (partial, io.EOF) via io.ErrUnexpectedEOF: in that case `current`
// is still a full chunk that must be flushed as non-final and `next` is the
// trailing partial that must be emitted as the final chunk. Emitting only
// `current` with Final=true would silently drop the trailing bytes and
// truncate the stream to the previous chunkSize boundary on the receiver.
func streamReaderChunks(stream pb.EtcdRaft_SendSnapshotClient, header []byte, buffered *bufio.Reader, current []byte, chunkSize int) error {
	first := true
	for {
		next, nextErr := readSnapshotChunk(buffered, chunkSize)
		final := errors.Is(nextErr, io.EOF)
		if nextErr != nil && !final {
			return nextErr
		}
		isLast := final && len(next) == 0
		metadata := header
		if !first {
			metadata = nil
		}
		first = false
		if err := sendSnapshotChunk(stream, &pb.EtcdRaftSnapshotChunk{
			Metadata: metadata,
			Chunk:    current,
			Final:    isLast,
		}); err != nil {
			return err
		}
		if isLast {
			return nil
		}
		if final {
			return sendSnapshotChunk(stream, &pb.EtcdRaftSnapshotChunk{
				Chunk: next,
				Final: true,
			})
		}
		current = next
	}
}

func readSnapshotChunk(reader *bufio.Reader, chunkSize int) ([]byte, error) {
	chunk := make([]byte, chunkSize)
	n, err := io.ReadFull(reader, chunk)
	switch {
	case err == nil:
		return chunk[:n], nil
	case errors.Is(err, io.ErrUnexpectedEOF):
		// io.ReadFull reports ErrUnexpectedEOF on the final short read from an
		// otherwise healthy stream. Treat that as the last chunk rather than a
		// corrupted snapshot so the trailing partial payload is still sent.
		return chunk[:n], io.EOF
	case errors.Is(err, io.EOF):
		return nil, io.EOF
	default:
		return nil, errors.WithStack(err)
	}
}

func transportContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	if timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

func (t *GRPCTransport) peerByIdentity(id string, address string) (Peer, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, peer := range t.peers {
		if id != "" && peer.ID != id {
			continue
		}
		if address != "" && peer.Address != address {
			continue
		}
		return peer, true
	}
	return Peer{}, false
}

func (t *GRPCTransport) handle(ctx context.Context, msg raftpb.Message) error {
	if msg.GetType() == raftpb.MsgProp {
		return errors.WithStack(errPeerProposalForbidden)
	}
	t.mu.RLock()
	handler := t.handler
	protected := t.peerSession
	t.mu.RUnlock()
	if handler == nil {
		return errors.WithStack(errTransportHandlerNil)
	}
	if protected != nil {
		var err error
		ctx, err = protected.owner.CaptureReceived(ctx)
		if err != nil {
			return errors.WithStack(err)
		}
	}
	return errors.WithStack(handler(ctx, msg))
}

// Capture the receive mode and callbacks once at RPC entry. File-backed
// streams spool beside the canonical destination for same-filesystem linking.
func (t *GRPCTransport) snapshotReceive() snapshotReceive {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.snapshotReceiveLocked()
}

func (t *GRPCTransport) snapshotReceiveLocked() snapshotReceive {
	r := snapshotReceive{placement: t.spoolDir, fsmSnapDir: t.fsmSnapDir, prepare: t.prepareFSMWrite, protect: t.protectFSMWrite, unprotect: t.unprotectFSMWrite}
	r.preflight = t.snapshotPreflight
	if t.fsmSnapDir != "" {
		r.placement = t.fsmSnapDir
		if t.peerSession != nil {
			r.engine = t.syncSnapshotReceiver
		}
	}
	return r
}

func (r *snapshotReceive) read(stream pb.EtcdRaft_SendSnapshotServer) (raftpb.Message, error) {
	metadata, first, err := r.preflightSnapshotStream(stream.Context(), stream)
	if err != nil {
		return raftpb.Message{}, err
	}
	return r.readPinned(stream, nil, metadata, first)
}

type plaintextSnapshotPin struct {
	file  *os.File
	owner *Engine
}

func (pin *plaintextSnapshotPin) removeIfUnreferenced(path string, index uint64) error {
	// A standalone transport has no checkpoint publication lock or
	// descriptor inventory. Only the directory owner can reclaim this link.
	if pin.owner == nil {
		return nil
	}
	pin.owner.snapshotMu.Lock()
	defer pin.owner.snapshotMu.Unlock()
	free, err := pin.owner.receivedPathUnreferencedLocked(index)
	if !free || err != nil {
		return err
	}
	file, err := pin.file.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	current, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	if !os.SameFile(file, current) {
		return nil
	}
	if err := os.Remove(path); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(snapshotSyncDir(filepath.Dir(path)))
}

func (pin *plaintextSnapshotPin) open(r *snapshotReceive, spool *snapshotSpool) error {
	if pin == nil || r.engine != nil || r.fsmSnapDir == "" {
		return nil
	}
	file, err := os.Open(spool.path)
	pin.file = file
	return errors.WithStack(err)
}

func (r *snapshotReceive) readPinned(stream pb.EtcdRaft_SendSnapshotServer, pin *plaintextSnapshotPin,
	metadata raftpb.Message, firstPayloadChunk *pb.EtcdRaftSnapshotChunk,
) (raftpb.Message, error) {
	if err := r.acquire(metadata); err != nil {
		if errors.Is(err, errReceivedFSMSnapshotStale) {
			return raftpb.Message{}, errors.WithStack(errReceivedFSMSnapshotUnprotected)
		}
		return raftpb.Message{}, err
	}
	preparedFSMWrite := r.lease != nil || maybePrepareReceivedFSMSnapshotWrite(metadata, r.fsmSnapDir, r.prepare, true)
	protection, err := protectReceivedSnapshotMetadata(metadata, r.fsmSnapDir, r.protect, r.unprotect)
	if err != nil {
		return raftpb.Message{}, err
	}
	defer protection.releaseUnlessHandedOff()
	spool, err := newReceiveSnapshotSpool(r.placement)
	if err != nil {
		return raftpb.Message{}, err
	}
	spool.lease = r.lease
	spool.pin = pin
	defer func() {
		// Log rather than swallow: a Close failure here points at a
		// half-written spool file we couldn't clean up (disk full,
		// permission flip mid-stream, …). Once FinalizeAsFSMFile has
		// transferred ownership, Close is a no-op so this only fires on
		// the unhappy paths that actually need an operator to look.
		if closeErr := spool.Close(); closeErr != nil {
			slog.Warn("snapshot spool close failed",
				"spool_dir", r.placement,
				"err", closeErr,
			)
		}
	}()

	if err := pin.open(r, spool); err != nil {
		return raftpb.Message{}, err
	}
	msg, payloadBytes, err := drainSnapshotChunksFrom(
		stream,
		spool,
		r.fsmSnapDir,
		r.prepare,
		r.protect,
		r.unprotect,
		metadata,
		firstPayloadChunk,
		preparedFSMWrite,
		protection.protected || r.lease != nil,
	)
	if err != nil {
		return raftpb.Message{}, err
	}
	protection.handoff()
	index := msg.GetSnapshot().GetMetadata().GetIndex()
	slog.Info("etcd raft snapshot stream received",
		"index", index,
		"from", msg.GetFrom(),
		"payload_bytes", payloadBytes,
		"format", snapshotDataFormatLabel(msg.Snapshot),
	)
	return msg, nil
}

// Returned before consuming payload chunks. A later protection failure may
// mean the body has already been consumed and cannot be read again.
var errReceivedFSMSnapshotUnprotected = errors.Wrap(errReceivedFSMSnapshotStale, "snapshot file could not be reserved")

type receivedSnapshotProtection struct {
	index       uint64
	protected   bool
	handedOff   bool
	unprotectFn func(uint64)
}

func protectReceivedSnapshotMetadata(
	metadata raftpb.Message,
	fsmSnapDir string,
	protectFn func(uint64) bool,
	unprotectFn func(uint64),
) (receivedSnapshotProtection, error) {
	if fsmSnapDir == "" || metadata.Snapshot == nil {
		return receivedSnapshotProtection{}, nil
	}
	index := metadata.Snapshot.GetMetadata().GetIndex()
	if index == 0 || protectFn == nil {
		return receivedSnapshotProtection{}, nil
	}
	if !protectFn(index) {
		return receivedSnapshotProtection{}, errors.WithStack(errReceivedFSMSnapshotUnprotected)
	}
	return receivedSnapshotProtection{
		index:       index,
		protected:   true,
		unprotectFn: unprotectFn,
	}, nil
}

func (p *receivedSnapshotProtection) handoff() {
	if p == nil {
		return
	}
	p.handedOff = true
}

func (p *receivedSnapshotProtection) releaseUnlessHandedOff() {
	if p == nil || !p.protected || p.handedOff || p.unprotectFn == nil {
		return
	}
	p.unprotectFn(p.index)
}

// drainSnapshotChunks consumes the SendSnapshot stream into spool, computes
// CRC32C over the payload bytes as they hit disk, and on the final chunk
// hands off to finalizeReceivedSnapshot — which decides between the
// streaming-token path (rename to fsmSnapDir/<index>.fsm + 17-byte token
// in Snapshot.Data) and the legacy materialize fallback. Extracted from
// receiveSnapshotStream so that function stays under cyclop's complexity
// budget.
func drainSnapshotChunks(
	stream pb.EtcdRaft_SendSnapshotServer,
	spool *snapshotSpool,
	fsmSnapDir string,
	prepareFn func(uint64) error,
	protectFn func(uint64) bool,
	unprotectFn func(uint64),
) (raftpb.Message, int64, error) {
	var metadata raftpb.Message
	return drainSnapshotChunksFrom(stream, spool, fsmSnapDir, prepareFn, protectFn, unprotectFn, metadata, nil, false, false)
}

func drainSnapshotChunksFrom(
	stream pb.EtcdRaft_SendSnapshotServer,
	spool *snapshotSpool,
	fsmSnapDir string,
	prepareFn func(uint64) error,
	protectFn func(uint64) bool,
	unprotectFn func(uint64),
	metadata raftpb.Message,
	firstPayloadChunk *pb.EtcdRaftSnapshotChunk,
	preparedFSMWrite bool,
	preprotected bool,
) (raftpb.Message, int64, error) {
	seenMetadata := metadata.Snapshot != nil
	// Wrap spool with crc32CWriter so the CRC accumulates as bytes hit
	// disk. The CRC is only meaningful when we have an fsmSnapDir to
	// finalize into; the legacy fallback path discards it. Cost is
	// hashing speed (~GB/s on modern x86 with SSE 4.2 PCLMULQDQ), well
	// above gRPC stream throughput so the wrapper is invisible in
	// profiles.
	crcWriter := newCRC32CWriter(spool)

	var payloadBytes int64
	for {
		chunk, err := nextSnapshotChunk(stream, &firstPayloadChunk)
		if err != nil {
			return raftpb.Message{}, 0, err
		}
		seen, err := appendSnapshotChunkMetadata(&metadata, chunk, seenMetadata)
		if err != nil {
			return raftpb.Message{}, 0, err
		}
		seenMetadata = seen
		if !seenMetadata && len(chunk.Chunk) > 0 {
			return raftpb.Message{}, 0, errors.WithStack(errSnapshotMetadataNil)
		}
		if !preparedFSMWrite {
			preparedFSMWrite = maybePrepareReceivedFSMSnapshotWrite(metadata, fsmSnapDir, prepareFn, seenMetadata)
		}
		if err := writeSnapshotChunkPayload(crcWriter, chunk); err != nil {
			return raftpb.Message{}, 0, err
		}
		payloadBytes += int64(len(chunk.Chunk))
		if chunk.Final {
			msg, err := finalizeReceivedSnapshot(metadata, spool, crcWriter.Sum32(), fsmSnapDir, protectFn, unprotectFn, seenMetadata, preprotected)
			if err != nil {
				return raftpb.Message{}, 0, err
			}
			return msg, payloadBytes, nil
		}
	}
}

func nextSnapshotChunk(
	stream pb.EtcdRaft_SendSnapshotServer,
	firstPayloadChunk **pb.EtcdRaftSnapshotChunk,
) (*pb.EtcdRaftSnapshotChunk, error) {
	if *firstPayloadChunk != nil {
		chunk := *firstPayloadChunk
		*firstPayloadChunk = nil
		return chunk, nil
	}
	return recvSnapshotChunk(stream)
}

func receiveSnapshotMetadata(
	ctx context.Context,
	stream pb.EtcdRaft_SendSnapshotServer,
) (raftpb.Message, *pb.EtcdRaftSnapshotChunk, error) {
	var metadata raftpb.Message
	seenMetadata := false
	for {
		if err := ctx.Err(); err != nil {
			return raftpb.Message{}, nil, errors.WithStack(err)
		}
		chunk, err := recvSnapshotChunk(stream)
		if err != nil {
			return raftpb.Message{}, nil, err
		}
		seen, err := appendSnapshotChunkMetadata(&metadata, chunk, seenMetadata)
		if err != nil {
			return raftpb.Message{}, nil, err
		}
		seenMetadata = seen
		if !seenMetadata && len(chunk.Chunk) > 0 {
			return raftpb.Message{}, nil, errors.WithStack(errSnapshotMetadataNil)
		}
		if seenMetadata {
			firstPayloadChunk := &pb.EtcdRaftSnapshotChunk{
				Chunk: chunk.Chunk,
				Final: chunk.Final,
			}
			return metadata, firstPayloadChunk, nil
		}
		if chunk.Final {
			return raftpb.Message{}, nil, errors.WithStack(errSnapshotMetadataNil)
		}
	}
}

func recvSnapshotChunk(stream pb.EtcdRaft_SendSnapshotServer) (*pb.EtcdRaftSnapshotChunk, error) {
	chunk, err := stream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.WithStack(errSnapshotStreamShort)
		}
		return nil, errors.WithStack(err)
	}
	return chunk, nil
}

// finalizeReceivedSnapshot picks between the streaming-token path (when an
// fsmSnapDir is wired and the snapshot's metadata index is non-zero) and the
// legacy in-memory path. The streaming path renames the spool file in place
// to fsmSnapPath(fsmSnapDir, index), embeds a 17-byte EKVT token in
// Snapshot.Data, and lets restoreSnapshotState read the payload off disk via
// io.Reader — heap usage stays flat regardless of FSM size, eliminating the
// 1.35-GiB-FSM × 2.5-GiB-container OOM hazard observed in the 2026-05-08
// incident. The legacy path is preserved for tests and legacy receivers
// that have not wired a snapshot directory.
func finalizeReceivedSnapshot(
	metadata raftpb.Message,
	spool *snapshotSpool,
	crc32c uint32,
	fsmSnapDir string,
	protectFn func(uint64) bool,
	unprotectFn func(uint64),
	seenMetadata bool,
	preprotected bool,
) (raftpb.Message, error) {
	if !seenMetadata || !validReceivedSnapshotMetadata(&metadata) {
		return raftpb.Message{}, errors.WithStack(errSnapshotMetadataNil)
	}
	index := metadata.Snapshot.GetMetadata().GetIndex()
	if fsmSnapDir == "" {
		// Legacy receivers without a snapshot directory materialize the body.
		return buildSnapshotMessage(metadata, spool, seenMetadata)
	}
	protected, err := protectReceivedSnapshotForFinalize(index, preprotected, protectFn)
	if err != nil {
		return raftpb.Message{}, err
	}
	if err := spool.FinalizeAsFSMFile(fsmSnapDir, index, crc32c); err != nil {
		releaseFinalizeSnapshotProtection(index, protected, preprotected, unprotectFn)
		return raftpb.Message{}, err
	}
	metadata.Snapshot.Data = encodeSnapshotToken(index, crc32c)
	if lease := spool.lease; lease != nil {
		lease.token = string(metadata.Snapshot.Data)
		if !lease.matches(metadata.Snapshot) {
			return raftpb.Message{}, errors.WithStack(errSnapshotMetadataNil)
		}
	}
	return metadata, nil
}

func protectReceivedSnapshotForFinalize(index uint64, preprotected bool, protectFn func(uint64) bool) (bool, error) {
	if preprotected {
		return true, nil
	}
	if protectFn == nil {
		return false, nil
	}
	if !protectFn(index) {
		return false, errors.WithStack(errReceivedFSMSnapshotStale)
	}
	return true, nil
}

func releaseFinalizeSnapshotProtection(index uint64, protected bool, preprotected bool, unprotectFn func(uint64)) {
	if !protected || preprotected || unprotectFn == nil {
		return
	}
	unprotectFn(index)
}

func maybePrepareReceivedFSMSnapshotWrite(
	metadata raftpb.Message,
	fsmSnapDir string,
	prepareFn func(uint64) error,
	seenMetadata bool,
) bool {
	if fsmSnapDir == "" || !seenMetadata || metadata.Snapshot == nil {
		return false
	}
	index := metadata.Snapshot.GetMetadata().GetIndex()
	if index == 0 {
		return false
	}
	prepareReceivedFSMSnapshotWrite(fsmSnapDir, index, prepareFn)
	return true
}

func prepareReceivedFSMSnapshotWrite(fsmSnapDir string, index uint64, prepareFn func(uint64) error) {
	var err error
	if prepareFn != nil {
		err = prepareFn(index)
	} else {
		err = prepareFSMSnapshotWrite("", fsmSnapDir, index)
	}
	if err != nil {
		slog.Warn("failed to prepare received fsm snapshot write",
			"index", index,
			"error", err,
		)
	}
}

// snapshotDataFormatLabel exists purely for the structured log line on the
// receiver — it lets an operator distinguish a streaming-token receive
// (small heap, payload on disk) from a legacy materialization (heap holds
// the full payload) at a glance, without grepping for byte counts.
func snapshotDataFormatLabel(snap *raftpb.Snapshot) string {
	if snap == nil {
		return "nil"
	}
	if isSnapshotToken(snap.Data) {
		return "token"
	}
	return "inline"
}

func appendSnapshotChunkMetadata(metadata *raftpb.Message, chunk *pb.EtcdRaftSnapshotChunk, seenMetadata bool) (bool, error) {
	if len(chunk.Metadata) > 0 {
		if seenMetadata {
			return false, errors.WithStack(errSnapshotMetadataDuplicate)
		}
		if err := proto.Unmarshal(chunk.Metadata, metadata); err != nil {
			return false, errors.WithStack(err)
		}
		if !validReceivedSnapshotMetadata(metadata) {
			return false, errors.WithStack(errSnapshotMetadataNil)
		}
		if err := validateIncomingSnapshot(metadata.GetSnapshot()); err != nil {
			return false, err
		}
		seenMetadata = true
	}
	return seenMetadata, nil
}

func writeSnapshotChunkPayload(payload io.Writer, chunk *pb.EtcdRaftSnapshotChunk) error {
	if len(chunk.Chunk) > 0 {
		if _, err := payload.Write(chunk.Chunk); err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}

func buildSnapshotMessage(metadata raftpb.Message, spool *snapshotSpool, seenMetadata bool) (raftpb.Message, error) {
	if !seenMetadata || metadata.Snapshot == nil {
		return raftpb.Message{}, errors.WithStack(errSnapshotMetadataNil)
	}
	// RawNode.Step still consumes snapshot payloads as an in-memory []byte, so
	// the transport can only delay materialization until the full stream has
	// been received and bounded on disk.
	payload, err := spool.Bytes()
	if err != nil {
		return raftpb.Message{}, err
	}
	metadata.Snapshot.Data = payload
	return metadata, nil
}
