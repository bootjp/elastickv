package kv

import (
	"bytes"
	"context"
	"encoding/base64"

	"github.com/bootjp/elastickv/internal/memcomparable"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// HasDynamoItemMeta identifies V5 even when the body is malformed. A bare
// transaction must never be a second way to submit the new receipt rule.
func HasDynamoItemMeta(req *pb.Request) bool {
	if len(req.GetMutations()) == 0 {
		return false
	}
	m := req.Mutations[0]
	return isTxnMetaKey(m.GetKey()) && len(m.GetValue()) != 0 && m.Value[0] == txnMetaVersionV5
}

func hasDynamoItemAttempt(reqs []*pb.Request) bool {
	for _, req := range reqs {
		if HasDynamoItemMeta(req) {
			return true
		}
	}
	return false
}

func marshalDynamoItemFrame(req *pb.Request) ([]byte, error) {
	if !validDynamoItemRequest(req) {
		return nil, ErrInvalidRequest
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
	if err != nil || len(raw) >= maxMarshaledCommandSize-len(raftengine.DynamoItemFrame) {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	return append([]byte(raftengine.DynamoItemFrame), raw...), nil
}

// DecodeDynamoItemRaftPayload accepts exactly one canonical, one-phase
// transaction. Admission, bootstrap and replay share this decoder.
func DecodeDynamoItemRaftPayload(data []byte) (*pb.Request, error) {
	if !raftengine.IsDynamoItemFrame(data) || len(data) >= maxMarshaledCommandSize {
		return nil, ErrInvalidRequest
	}
	req := new(pb.Request)
	if err := proto.Unmarshal(data[len(raftengine.DynamoItemFrame):], req); err != nil {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	canonical, err := marshalDynamoItemFrame(req)
	if err != nil || !bytes.Equal(canonical, data) {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	return req, nil
}

func validItemAttemptOperation(req *OperationGroup[OP]) bool {
	if !req.IsTxn || req.StartTS == 0 || len(req.Elems) == 0 || req.Elems[0] == nil || !bytes.Equal(req.PrimaryKey, req.Elems[0].Key) {
		return false
	}
	meta := TxnMeta{PrimaryKey: req.PrimaryKey, AttemptID: req.TxnAttemptID, CommitTS: req.CommitTS, PrevCommitTS: req.PrevCommitTS}
	if !validStampCandidate(meta, req.StartTS) {
		return false
	}
	return validItemOps(req.Elems)
}

// The unstamped form is only a handoff between dispatch and the verified
// owner. Durable codecs and the Raft frame require a positive commit TS.
func pendingDynamoItemMeta(m TxnMeta) bool {
	return m.CommitTS == 0 && m.PrevCommitTS == 0 && validDynamoItemIdentity(m)
}

func encodeOnePhaseTxnMeta(meta TxnMeta) []byte {
	if meta.DynamoItemReceipt && pendingDynamoItemMeta(meta) {
		return encodeDynamoItemMeta(meta)
	}
	return EncodeTxnMeta(meta)
}

// DecodeTxnMetaForLeaderStamp is for the verified local and remote owner
// before proposal. Only a canonical first one-phase item request may
// carry V5 with no timestamp. Never use it for replay or Raft admission.
func DecodeTxnMetaForLeaderStamp(req *pb.Request) (TxnMeta, error) {
	if len(req.GetMutations()) == 0 {
		return TxnMeta{}, ErrTxnMetaMissing
	}
	header := req.Mutations[0]
	raw := header.GetValue()
	if !HasDynamoItemMeta(req) {
		return DecodeTxnMeta(raw)
	}
	if !validItemEnvelope(req) || !validDynamoHeader(header) {
		return TxnMeta{}, ErrTxnInvalidMeta
	}
	meta, err := decodeTxnMetaV4(raw)
	if err != nil || !validStampCandidate(meta, req.Ts) {
		return TxnMeta{}, errors.Join(ErrTxnInvalidMeta, err)
	}
	meta.DynamoItemReceipt = true
	if !bytes.Equal(raw, encodeOnePhaseTxnMeta(meta)) || !validItemWrites(meta.PrimaryKey, req.Mutations[1:]) {
		return TxnMeta{}, ErrTxnInvalidMeta
	}
	return meta, nil
}

func validStampCandidate(meta TxnMeta, startTS uint64) bool {
	return pendingDynamoItemMeta(meta) || validStampedItem(meta, startTS)
}

func validStampedItem(meta TxnMeta, startTS uint64) bool {
	return validDynamoItemMeta(meta) && meta.CommitTS > startTS && (meta.PrevCommitTS == 0 || meta.PrevCommitTS > startTS)
}

func validItemOps(elems []*Elem[OP]) bool {
	for _, e := range elems {
		if e == nil || (e.Op != Put && e.Op != Del) {
			return false
		}
	}
	return true
}

func validItemEnvelope(req *pb.Request) bool {
	return req.GetIsTxn() && req.Phase == pb.Phase_NONE && req.Ts != 0 && len(req.Mutations) >= 2 &&
		len(req.ProtoReflect().GetUnknown()) == 0 && len(req.TimestampBindingOperationId) == 0 && req.VersionCasGroupId == 0 &&
		req.TimestampBindingAdmissionTerm == 0 && len(req.WriteFenceBypassKeys) == 0
}

func validDynamoHeader(header *pb.Mutation) bool {
	return validDynamoMutation(header) && header.Op == pb.Op_PUT && bytes.Equal(header.Key, txnMetaPrefixBytes)
}

func validDynamoItemRequest(req *pb.Request) bool {
	if !validItemEnvelope(req) {
		return false
	}
	header := req.Mutations[0]
	meta, muts, err := extractTxnMeta(req.Mutations)
	if err != nil || !meta.DynamoItemReceipt || !validStampedItem(meta, req.Ts) || !validDynamoHeader(header) || !bytes.Equal(header.Value, EncodeTxnMeta(meta)) {
		return false
	}
	return validItemWrites(meta.PrimaryKey, muts)
}

func validDynamoMutation(m *pb.Mutation) bool {
	return m != nil && (m.Op == pb.Op_PUT || (m.Op == pb.Op_DEL && len(m.Value) == 0)) &&
		!m.RequireAbsent && !usesCAS(m) && m.CommitTsValueOffset == 0 && len(m.ProtoReflect().GetUnknown()) == 0
}

func validTableMutation(m *pb.Mutation, table []byte) bool {
	return validDynamoMutation(m) && bytes.Equal(dynamoRouteKey(m.Key), table)
}

// IsDynamoItemAttempt identifies single-item writes using either receipt format.
func IsDynamoItemAttempt(req *pb.Request) bool {
	if HasDynamoItemMeta(req) {
		return true
	}
	if req == nil || !req.IsTxn || req.Phase != pb.Phase_NONE {
		return false
	}
	meta, muts, err := extractTxnMeta(req.Mutations)
	if err != nil || len(meta.AttemptID) != txnAttemptIDSize || len(muts) == 0 {
		return false
	}
	primary := muts[0].GetKey()
	_, valid := dynamoPhysicalGeneration(primary, dynamoItemPrefixBytes)
	return valid && bytes.Equal(dynamoRouteKey(meta.PrimaryKey), dynamoRouteKey(primary)) && validItemWrites(primary, muts)
}

func validItemWrites(primary []byte, muts []*pb.Mutation) bool {
	if len(muts) == 0 || !bytes.Equal(muts[0].GetKey(), primary) {
		return false
	}
	table := dynamoRouteKey(primary)
	generation, _ := dynamoPhysicalGeneration(primary, dynamoItemPrefixBytes)
	seen := make(map[string]struct{}, len(muts))
	sourceDeleted := false
	for i, m := range muts {
		if !validTableMutation(m, table) {
			return false
		}
		if _, exists := seen[string(m.Key)]; exists {
			return false
		}
		seen[string(m.Key)] = struct{}{}
		if i == 0 {
			continue
		}
		if indexGen, ok := dynamoPhysicalGeneration(m.Key, dynamoGSIPrefixBytes); ok {
			if !validItemIndex(muts[0], m, generation, indexGen) {
				return false
			}
			continue
		}
		if !validSourceDelete(muts[0], m, generation, sourceDeleted) {
			return false
		}
		sourceDeleted = true
	}
	return true
}

// A write can migrate one old physical location to its new encoding.
// Its cleanup delete must not become the primary.
func validSourceDelete(item, source *pb.Mutation, generation uint64, alreadyDeleted bool) bool {
	sourceGen, ok := dynamoPhysicalGeneration(source.Key, dynamoItemPrefixBytes)
	return ok && sourceGen < generation && !alreadyDeleted && item.Op == pb.Op_PUT && source.Op == pb.Op_DEL
}

func validItemIndex(item, index *pb.Mutation, generation, indexGen uint64) bool {
	if index.Op == pb.Op_DEL {
		return indexGen <= generation
	}
	return item.Op == pb.Op_PUT && indexGen == generation && bytes.Equal(index.Value, item.Key)
}

func (f *kvFSM) applyDynamoReceiptFrame(ctx context.Context, data []byte) any {
	if !raftengine.IsDynamoItemFrame(data) {
		return f.applyDynamoActivation(ctx, data)
	}
	req, err := DecodeDynamoItemRaftPayload(data)
	if err != nil {
		return haltErr(err)
	}
	if err := requireDynamoActivation(ctx, f.store, f.shardGroupID, nil); err != nil {
		return haltErr(err)
	}
	return f.applyDecodedRaftData(ctx, data, []*pb.Request{req})
}

func validDynamoIndexTail(tail []byte) bool {
	name, data, ok := bytes.Cut(tail, []byte("|"))
	return ok && len(name) > 0 && len(data) > 0
}

func validDynamoPhysicalTail(prefix, tail []byte) bool {
	switch {
	case bytes.Equal(prefix, dynamoItemPrefixBytes):
		return validDynamoItemTail(tail)
	case bytes.Equal(prefix, dynamoGSIPrefixBytes):
		return validDynamoIndexTail(tail)
	default:
		return false
	}
}

// An ordered item has a complete hash segment and an optional range segment.
// Legacy items have two canonical URL-base64 segments and retain the separator
// even if there is no range key.
func validDynamoItemTail(tail []byte) bool {
	if bytes.IndexByte(tail, 0) >= 0 {
		var scratch [128]byte
		_, rest, ok := memcomparable.ConsumeSegment(scratch[:0], tail)
		if !ok || len(rest) == 0 {
			return ok
		}
		_, rest, ok = memcomparable.ConsumeSegment(scratch[:0], rest)
		return ok && len(rest) == 0
	}
	hash, rangeKey, ok := bytes.Cut(tail, []byte("|"))
	return ok && validDynamoLegacyKeySegment(hash) && validDynamoLegacyKeySegment(rangeKey)
}

func validDynamoLegacyKeySegment(segment []byte) bool {
	if bytes.ContainsAny(segment, "\r\n") {
		return false
	}
	_, err := base64.RawURLEncoding.Strict().DecodeString(string(segment))
	return err == nil
}
