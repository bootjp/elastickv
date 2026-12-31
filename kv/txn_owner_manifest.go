package kv

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"slices"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	ownerNonceSize       = 16
	ownerPrefixSize      = ownerNonceSize + uint64FieldSize
	ownerParticipantSize = uint64FieldSize + sha256.Size
	ownerDomain          = "elastickv/2pc/owner/v1\x00"
)

func manifestOwner(manifest []byte) txnOwner {
	h := sha256.New()
	_, _ = h.Write([]byte(ownerDomain))
	_, _ = h.Write(manifest)
	var owner txnOwner
	h.Sum(owner[:0])
	return owner
}

// bindTxnOwner runs once on private request headers before sending any
// participant a PREPARE. The nonce distinguishes even byte-identical calls.
// The digests prevent reuse of an owner on disjoint secondary keys.
func bindTxnOwner(reqs map[uint64]*pb.Request, primary uint64) (txnOwner, error) {
	manifest, err := buildOwnerManifest(reqs, primary)
	if err != nil {
		return txnOwner{}, err
	}
	owner := manifestOwner(manifest)
	for gid, r := range reqs {
		if err := attachTxnOwner(gid == primary, r, owner, manifest); err != nil {
			return txnOwner{}, err
		}
	}
	return owner, nil
}

func buildOwnerManifest(reqs map[uint64]*pb.Request, primary uint64) ([]byte, error) {
	if primary == 0 || reqs[primary] == nil || len(reqs) > (maxMarshaledCommandSize-ownerPrefixSize)/ownerParticipantSize {
		return nil, errors.WithStack(ErrTxnInvalidMeta)
	}
	manifest := make([]byte, ownerNonceSize, ownerPrefixSize+len(reqs)*ownerParticipantSize)
	if _, err := rand.Read(manifest); err != nil {
		return nil, errors.WithStack(err)
	}
	manifest = binary.BigEndian.AppendUint64(manifest, primary)
	for _, gid := range slices.Sorted(maps.Keys(reqs)) {
		r := reqs[gid]
		if gid == 0 || r == nil || len(r.Mutations) < 2 {
			return nil, errors.WithStack(ErrTxnInvalidMeta)
		}
		digest, err := ownerProjection(r)
		if err != nil {
			return nil, err
		}
		manifest = binary.BigEndian.AppendUint64(manifest, gid)
		manifest = append(manifest, digest[:]...)
	}
	return manifest, nil
}

func attachTxnOwner(primary bool, r *pb.Request, owner txnOwner, manifest []byte) error {
	m, _, err := extractTxnMeta(r.Mutations)
	if err != nil || m.Owner != (txnOwner{}) {
		return errors.Join(ErrTxnInvalidMeta, err)
	}
	// buildOwnerManifest just hashed this private request. Check the exact
	// input header here. Recipients independently recompute the digest.
	if r.TimestampAdmissionFloor != 0 || !bytes.Equal(r.Mutations[0].GetValue(), ownerBaseMeta(m)) ||
		ownerContainsPrimary(r, m.PrimaryKey) != primary {
		return errors.WithStack(ErrTxnInvalidMeta)
	}
	m.Owner, m.OwnerManifest = owner, manifest
	r.Mutations[0].Value = EncodeTxnMeta(m)
	if len(r.Mutations[0].Value) == 0 || proto.Size(r) >= maxMarshaledCommandSize-ownerFrameOverhead {
		return errors.WithStack(ErrTxnInvalidMeta)
	}
	if r.Phase != pb.Phase_PREPARE || !validOwnerPhase(r, m) {
		return errors.WithStack(ErrTxnInvalidMeta)
	}
	return nil
}

func ownerProjection(r *pb.Request) ([sha256.Size]byte, error) {
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(r)
	if err != nil {
		return [sha256.Size]byte{}, errors.WithStack(err)
	}
	return sha256.Sum256(raw), nil
}

func validateOwnerProjection(group uint64, r *pb.Request, m TxnMeta) error {
	if !validOwnerPhase(r, m) || r.Phase != pb.Phase_PREPARE || m.Owner != manifestOwner(m.OwnerManifest) {
		return errors.WithStack(ErrTxnInvalidMeta)
	}
	primary, expected, ok := ownerParticipant(m.OwnerManifest, group)
	if !ok || ownerContainsPrimary(r, m.PrimaryKey) != (group == primary) {
		return errors.WithStack(ErrTxnInvalidMeta)
	}
	// Restore the V1/V3 header that was hashed before the owner existed.
	// The leader may advance the Phase-D epoch, never a data timestamp.
	projection := ownerProjectionView(r, m)
	digest, err := ownerProjection(projection)
	if err != nil || !bytes.Equal(digest[:], expected) {
		return errors.Join(ErrTxnInvalidMeta, err)
	}
	return nil
}

// ownerProjectionView borrows every unmodified field for the duration of
// marshaling. Copy the mutation slice and its header before replacing them.
// In particular, never clone the (potentially large) read set or values.
func ownerProjectionView(r *pb.Request, m TxnMeta) *pb.Request {
	view := &pb.Request{}
	dst := view.ProtoReflect()
	r.ProtoReflect().Range(func(field protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		dst.Set(field, v)
		return true
	})
	view.TimestampAdmissionFloor = 0
	view.Mutations = slices.Clone(r.Mutations)
	view.Mutations[0] = &pb.Mutation{Op: pb.Op_PUT, Key: txnMetaPrefixBytes, Value: ownerBaseMeta(m)}
	return view
}

func ownerParticipant(manifest []byte, group uint64) (uint64, []byte, bool) {
	if len(manifest) < ownerPrefixSize+ownerParticipantSize || (len(manifest)-ownerPrefixSize)%ownerParticipantSize != 0 {
		return 0, nil, false
	}
	primary := binary.BigEndian.Uint64(manifest[ownerNonceSize:])
	var last uint64
	var digest []byte
	var hasPrimary bool
	for rest := manifest[ownerPrefixSize:]; len(rest) > 0; rest = rest[ownerParticipantSize:] {
		id := binary.BigEndian.Uint64(rest)
		if id <= last {
			return 0, nil, false
		}
		last = id
		hasPrimary = hasPrimary || id == primary
		if id == group {
			digest = rest[uint64FieldSize:ownerParticipantSize]
		}
	}
	return primary, digest, hasPrimary && digest != nil
}

func ownerContainsPrimary(r *pb.Request, primary []byte) bool {
	for _, mutation := range r.Mutations[1:] {
		if bytes.Equal(mutation.GetKey(), primary) {
			return true
		}
	}
	return false
}
