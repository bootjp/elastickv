package etcd

import (
	"bytes"
	"encoding/json"
	"net"
	"net/netip"
	"net/url"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
)

// The signature covers this field. Strip it before handing the message to
// RawNode. Snapshots carrying a roster use the versioned snapshot RPC.
const mvccSenderRouteWireTag protowire.Number = 1002

const (
	mvccBinaryRouteVersion        = byte(1)
	maxMVCCSenderRouteBytes       = 1 << 20 // JSON sender route
	maxMVCCNewRouteIDBytes        = 256
	maxMVCCRouteAddressBytes      = 512
	maxMVCCSnapshotInventoryBytes = maxWALSnapshotPeersBytes - walSnapshotPeersPrefixBytes
	maxMVCCBinaryRouteBytes       = maxMVCCSnapshotInventoryBytes + int(maxPersistedPeerStr) + maxMVCCRouteAddressBytes + 1 + 2*4
)

type mvccSenderRoute struct {
	ID      string
	Address string
	Peers   []Peer `json:"-"`
}

func appendMVCCSenderRouteWire(msg *raftpb.Message, id, address string, peers []Peer) error {
	_, _, found, err := scanMVCCSenderRouteWire(msg.ProtoReflect().GetUnknown())
	if err != nil || found {
		return errors.Join(errMVCCPeerParticipation, err)
	}
	route := mvccSenderRoute{ID: id, Address: address, Peers: peers}
	payload, err := encodeMVCCSenderRoute(msg.GetType(), route)
	if err != nil || len(payload) == 0 {
		return err
	}
	unknown := append([]byte(nil), msg.ProtoReflect().GetUnknown()...)
	unknown = protowire.AppendTag(unknown, mvccSenderRouteWireTag, protowire.BytesType)
	unknown = protowire.AppendBytes(unknown, payload)
	msg.ProtoReflect().SetUnknown(unknown)
	return nil
}

func encodeMVCCSenderRoute(kind raftpb.MessageType, route mvccSenderRoute) ([]byte, error) {
	if route.ID == "" && route.Address == "" && len(route.Peers) == 0 {
		return nil, nil
	}
	if !validMVCCSenderRoute(route) || (len(route.Peers) != 0 && kind != raftpb.MsgSnap) {
		return nil, errors.WithStack(errMVCCPeerParticipation)
	}
	if len(route.Peers) != 0 || len(route.ID) > maxMVCCNewRouteIDBytes {
		return encodeMVCCBinarySenderRoute(route)
	}
	payload, err := json.Marshal(route)
	return payload, errors.Wrap(err, "encode MVCC sender route")
}

// The roster must also fit in the receiver's WAL snapshot marker. Allow the
// persisted per-ID limit so long legacy IDs can round-trip without renaming.
func encodeMVCCBinarySenderRoute(route mvccSenderRoute) ([]byte, error) {
	if err := validateMVCCRouteInventoryBudget(route.Peers); err != nil {
		return nil, err
	}
	body := bytes.NewBuffer([]byte{mvccBinaryRouteVersion})
	if err := writeMVCCBinaryRouteHeader(body, route); err != nil {
		return nil, errors.Join(errMVCCPeerParticipation, err)
	}
	for _, peer := range route.Peers {
		if !validSnapshotPeerDescriptor(peer) || !validMVCCSenderRoute(mvccSenderRoute{ID: peer.ID, Address: peer.Address}) {
			return nil, errors.WithStack(errMVCCPeerParticipation)
		}
		if err := writePersistedPeerEntry(body, peer); err != nil {
			return nil, errors.Join(errMVCCPeerParticipation, err)
		}
	}
	return body.Bytes(), nil
}

func validateMVCCRouteInventoryBudget(peers []Peer) error {
	return checkMVCCRouteInventoryBudget(peers, false)
}

func checkMVCCRouteInventoryBudget(peers []Peer, reserveLocalAliases bool) error {
	if len(peers) > int(maxPersistedPeers) {
		return errors.Wrapf(errMVCCPeerParticipation, "authenticated snapshot roster is limited to %d members", maxPersistedPeers)
	}
	size := 4 // peer count
	for _, peer := range peers {
		addressBytes := len(peer.Address)
		if reserveLocalAliases {
			addressBytes = max(addressBytes, maxMVCCRouteAddressBytes)
		}
		size += walSnapshotPeerEntryOverhead + len(peer.ID) + addressBytes
		if size > maxMVCCSnapshotInventoryBytes {
			return errors.Wrapf(errMVCCPeerParticipation, "snapshot routes exceed WAL inventory size limit of %d bytes", maxMVCCSnapshotInventoryBytes)
		}
	}
	return nil
}

func writeMVCCBinaryRouteHeader(body *bytes.Buffer, route mvccSenderRoute) error {
	if err := writeString(body, route.ID); err != nil {
		return err
	}
	if err := writeString(body, route.Address); err != nil {
		return err
	}
	count, err := uint32Len(len(route.Peers))
	if err != nil {
		return err
	}
	return writeU32(body, count)
}

func extractMVCCSenderRouteWire(unknown []byte) (string, string, []Peer, []byte, error) {
	route, remaining, _, err := scanMVCCSenderRouteWire(unknown)
	return route.ID, route.Address, route.Peers, remaining, err
}

func scanMVCCSenderRouteWire(unknown []byte) (route mvccSenderRoute, remaining []byte, found bool, err error) {
	remaining = make([]byte, 0, len(unknown))
	for len(unknown) != 0 {
		number, kind, tagSize := protowire.ConsumeTag(unknown)
		if tagSize < 0 {
			return mvccSenderRoute{}, nil, false, errors.WithStack(errMVCCPeerParticipation)
		}
		valueSize := protowire.ConsumeFieldValue(number, kind, unknown[tagSize:])
		if valueSize < 0 {
			return mvccSenderRoute{}, nil, false, errors.WithStack(errMVCCPeerParticipation)
		}
		if number == mvccSenderRouteWireTag {
			if found {
				return mvccSenderRoute{}, nil, false, errors.WithStack(errMVCCPeerParticipation)
			}
			route, err = decodeMVCCSenderRouteField(kind, unknown[tagSize:])
			if err != nil {
				return mvccSenderRoute{}, nil, false, err
			}
			found = true
		} else {
			remaining = append(remaining, unknown[:tagSize+valueSize]...)
		}
		unknown = unknown[tagSize+valueSize:]
	}
	return route, remaining, found, nil
}

func decodeMVCCSenderRouteField(kind protowire.Type, encoded []byte) (mvccSenderRoute, error) {
	if kind != protowire.BytesType {
		return mvccSenderRoute{}, errors.WithStack(errMVCCPeerParticipation)
	}
	payload, n := protowire.ConsumeBytes(encoded)
	if n < 0 || len(payload) == 0 {
		return mvccSenderRoute{}, errors.WithStack(errMVCCPeerParticipation)
	}
	if payload[0] == mvccBinaryRouteVersion {
		if len(payload) > maxMVCCBinaryRouteBytes {
			return mvccSenderRoute{}, errors.WithStack(errMVCCPeerParticipation)
		}
		return decodeMVCCBinarySenderRoute(payload[1:])
	}
	var route mvccSenderRoute
	if len(payload) > maxMVCCSenderRouteBytes {
		return route, errors.WithStack(errMVCCPeerParticipation)
	}
	if err := json.Unmarshal(payload, &route); err != nil || !validMVCCSenderRoute(route) {
		return mvccSenderRoute{}, errors.Join(errMVCCPeerParticipation, err)
	}
	return route, nil
}

func decodeMVCCBinarySenderRoute(payload []byte) (mvccSenderRoute, error) {
	body := bytes.NewReader(payload)
	id, err := readString(body, maxPersistedPeerStr, "snapshot sender ID")
	if err != nil {
		return mvccSenderRoute{}, errors.Join(errMVCCPeerParticipation, err)
	}
	address, err := readString(body, maxMVCCRouteAddressBytes, "snapshot sender address")
	if err != nil {
		return mvccSenderRoute{}, errors.Join(errMVCCPeerParticipation, err)
	}
	route := mvccSenderRoute{ID: id, Address: address}
	if !validMVCCSenderRoute(route) {
		return mvccSenderRoute{}, errors.WithStack(errMVCCPeerParticipation)
	}
	route.Peers, err = readMVCCSnapshotRoutePeers(body)
	return route, err
}

func readMVCCSnapshotRoutePeers(body *bytes.Reader) ([]Peer, error) {
	if body.Len() > maxMVCCSnapshotInventoryBytes {
		return nil, errors.Wrap(errMVCCPeerParticipation, "snapshot routes exceed WAL inventory size limit")
	}
	count, err := readU32(body)
	if err != nil || count > maxPersistedPeers {
		return nil, errors.Join(errMVCCPeerParticipation, err)
	}
	peers := make([]Peer, 0, count)
	for range count {
		peer, err := readPeerEntry(body, peersFileVersionV2, maxPersistedPeerStr, maxMVCCRouteAddressBytes)
		if err != nil || !validSnapshotPeerDescriptor(peer) {
			return nil, errors.Join(errMVCCPeerParticipation, err)
		}
		peers = append(peers, peer)
	}
	if body.Len() != 0 {
		return nil, errors.WithStack(errMVCCPeerParticipation)
	}
	return peers, nil
}

func validMVCCSenderRoute(route mvccSenderRoute) bool {
	if route.ID == "" || route.Address == "" || len(route.ID) > int(maxPersistedPeerStr) || len(route.Address) > maxMVCCRouteAddressBytes ||
		!utf8.ValidString(route.ID) || !utf8.ValidString(route.Address) ||
		strings.TrimSpace(route.ID) != route.ID || strings.TrimSpace(route.Address) != route.Address {
		return false
	}
	return validMVCCDialTarget(route.Address)
}

func validMVCCDialTarget(target string) bool {
	if endpoint, ok := strings.CutPrefix(target, "dns:"); ok && !strings.HasPrefix(endpoint, "//") {
		// gRPC's DNS resolver also accepts the endpoint in URL.Opaque.
		target = endpoint
	} else if strings.Contains(target, "://") {
		target = mvccResolverEndpoint(target)
	}
	if target == "" || strings.ContainsAny(target, "/?#") || strings.IndexFunc(target, invalidMVCCAddressRune) >= 0 {
		return false
	}
	if _, err := netip.ParseAddr(target); err == nil {
		return true
	}
	if _, port, err := net.SplitHostPort(target); err == nil {
		return port != ""
	}
	// grpc.NewClient uses DNS by default and supplies port 443.
	_, _, err := net.SplitHostPort(target + ":443")
	return err == nil
}

func mvccResolverEndpoint(target string) string {
	if strings.IndexFunc(target, invalidMVCCAddressRune) >= 0 {
		return ""
	}
	parsed, err := url.Parse(target)
	if err != nil || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return ""
	}
	// DNS may use an explicit resolver authority.
	if parsed.Scheme != "dns" && (parsed.Scheme != "passthrough" || parsed.Host != "") {
		return ""
	}
	return strings.TrimPrefix(parsed.Path, "/")
}

func invalidMVCCAddressRune(r rune) bool {
	return unicode.IsSpace(r) || unicode.IsControl(r)
}
