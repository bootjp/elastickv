package kv

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func itemReceiptRequest(key []byte, start, commit, prev uint64, v string) *pb.Request {
	r := onePhaseReq(start, commit, prev, key, []byte(v))
	r.Mutations[0].Value[0] = txnMetaVersionV5
	return r
}

func TestDynamoItemRejectUnframed(t *testing.T) {
	t.Parallel()
	key := []byte(DynamoItemPrefix + "table|1|a\x00\x01")
	req := itemReceiptRequest(key, 10, 20, 0, "x")
	single, err := proto.Marshal(req)
	require.NoError(t, err)
	batch, err := proto.Marshal(&pb.RaftCommand{Requests: []*pb.Request{onePhaseReq(10, 12, 0, []byte("unrelated"), []byte("x")), req}})
	require.NoError(t, err)
	for _, data := range [][]byte{single, prependByte(raftEncodeSingle, single), batch, prependByte(raftEncodeBatch, batch)} {
		st := store.NewMVCCStore()
		f := newKVFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1))
		require.ErrorIs(t, f.ValidateAttemptProposal(t.Context(), 1, data, raftengine.RequiredFeatures{DynamoReceipts: true}, func() *raftengine.NativeConfiguration {
			return &raftengine.NativeConfiguration{Index: 1, Voters: []uint64{1}}
		}), ErrDynamoReceiptInactive)
		require.IsType(t, (*haltApplyResponse)(nil), f.Apply(data))
		require.Zero(t, st.LastCommitTS())
		require.NoError(t, st.Close())
	}
}

func TestDynamoItemFrameShape(t *testing.T) {
	t.Parallel()
	key := []byte(DynamoItemPrefix + "table|2|a\x00\x01")
	other := []byte(DynamoItemPrefix + "table|1|b\x00\x01")
	index := []byte(DynamoGSIPrefix + "table|2|idx|a")
	valid := itemReceiptRequest(key, 10, 20, 0, "v")
	valid.Mutations = append(valid.Mutations, &pb.Mutation{Op: pb.Op_DEL, Key: other}, &pb.Mutation{Op: pb.Op_PUT, Key: index, Value: key})
	valid.Mutations = append(valid.Mutations, &pb.Mutation{Op: pb.Op_DEL, Key: []byte(DynamoGSIPrefix + "table|1|idx|a")})
	data, err := marshalDynamoItemFrame(valid)
	require.NoError(t, err)
	got, err := DecodeDynamoItemRaftPayload(data)
	require.NoError(t, err)
	require.True(t, proto.Equal(valid, got))
	for _, data := range [][]byte{nil, data[:4], data[:len(data)-1], append(append([]byte(nil), data...), 8, 1), append(append([]byte(nil), data...), 0x98, 0x06, 1)} {
		_, err := DecodeDynamoItemRaftPayload(data)
		require.Error(t, err)
	}
	for name, mutate := range map[string]func(*pb.Request){
		"missing header":   func(r *pb.Request) { r.Mutations[0] = nil },
		"swapped":          func(r *pb.Request) { r.Mutations[1], r.Mutations[2] = r.Mutations[2], r.Mutations[1] },
		"duplicate GSI":    func(r *pb.Request) { r.Mutations = append(r.Mutations, proto.CloneOf(r.Mutations[3])) },
		"duplicate":        func(r *pb.Request) { r.Mutations[2].Key = key },
		"two puts":         func(r *pb.Request) { r.Mutations[2].Op = pb.Op_PUT },
		"same generation":  func(r *pb.Request) { r.Mutations[2].Key = []byte(DynamoItemPrefix + "table|2|c\x00\x01") },
		"newer generation": func(r *pb.Request) { r.Mutations[2].Key = []byte(DynamoItemPrefix + "table|3|c\x00\x01") },
		"two sources": func(r *pb.Request) {
			r.Mutations = append(r.Mutations, &pb.Mutation{Op: pb.Op_DEL, Key: []byte(DynamoItemPrefix + "table|1|c\x00\x01")})
		},
		"index delimiter":   func(r *pb.Request) { r.Mutations[3].Key = []byte(DynamoGSIPrefix + "table|2|idx") },
		"index name":        func(r *pb.Request) { r.Mutations[3].Key = []byte(DynamoGSIPrefix + "table|2||a") },
		"index data":        func(r *pb.Request) { r.Mutations[3].Key = []byte(DynamoGSIPrefix + "table|2|idx|") },
		"malformed index":   func(r *pb.Request) { r.Mutations[3].Key = []byte(DynamoGSIPrefix + "table|") },
		"foreign source":    func(r *pb.Request) { r.Mutations[2].Key = []byte(DynamoItemPrefix + "other|1|b\x00\x01") },
		"foreign index":     func(r *pb.Request) { r.Mutations[3].Key = []byte(DynamoGSIPrefix + "other|2|idx|a") },
		"older index put":   func(r *pb.Request) { r.Mutations[3].Key = []byte(DynamoGSIPrefix + "table|1|idx|a") },
		"newer index put":   func(r *pb.Request) { r.Mutations[3].Key = []byte(DynamoGSIPrefix + "table|3|idx|a") },
		"wrong index value": func(r *pb.Request) { r.Mutations[3].Value = other },
		"invalid delete":    func(r *pb.Request) { r.Mutations[2].Value = other },
		"cas":               func(r *pb.Request) { r.Mutations[1].ExpectedCommitTs = 11 },
		"zero commit":       func(r *pb.Request) { r.Ts = 20 },
		"other phase":       func(r *pb.Request) { r.Phase = pb.Phase_PREPARE },
		"bypass":            func(r *pb.Request) { r.WriteFenceBypassKeys = [][]byte{key} },
		"v4":                func(r *pb.Request) { r.Mutations[0].Value[0] = txnMetaVersionV4 },
	} {
		t.Run(name, func(t *testing.T) {
			r := proto.CloneOf(valid)
			mutate(r)
			_, err := marshalDynamoItemFrame(r)
			require.ErrorIs(t, err, ErrInvalidRequest)
			if name != "missing header" {
				raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(r)
				require.NoError(t, err)
				_, err = DecodeDynamoItemRaftPayload(append([]byte(raftengine.DynamoItemFrame), raw...))
				require.ErrorIs(t, err, ErrInvalidRequest)
			}
		})
	}
}

func TestDynamoItemKeyShape(t *testing.T) {
	t.Parallel()
	for _, suffix := range []string{"table|", "table||item", "|1|item", "table|1|", "table|x|item", "table|01|item", "table|18446744073709551616|x"} {
		r := itemReceiptRequest([]byte(DynamoItemPrefix+suffix), 10, 20, 0, "v")
		_, err := DecodeTxnMeta(r.Mutations[0].Value)
		require.ErrorIs(t, err, ErrTxnInvalidMeta, suffix)
	}
}

func TestDynamoItemKeySuffix(t *testing.T) {
	t.Parallel()
	for _, tail := range []string{"hash\x00\x01", "hash\x00\xffkey\x00\x01range\x00\x01", "aGFzaA|", "aGFzaA|cmFuZ2U"} {
		req := itemReceiptRequest([]byte(DynamoItemPrefix+"dGFibGU|1|"+tail), 10, 20, 0, "value")
		_, err := marshalDynamoItemFrame(req)
		require.NoError(t, err, "%q", tail)
	}
	for _, tail := range []string{"hash", "hash\x00", "hash\x00\x00", "hash\x00\x01trailing", "a\x00\x01b\x00\x01c\x00\x01", "aGFzaB|", "aGFz\naA|", "aGFzaA||"} {
		req := itemReceiptRequest([]byte(DynamoItemPrefix+"dGFibGU|1|"+tail), 10, 20, 0, "value")
		_, err := DecodeTxnMeta(req.Mutations[0].Value)
		require.ErrorIs(t, err, ErrTxnInvalidMeta, "%q", tail)
		_, err = marshalDynamoItemFrame(req)
		require.ErrorIs(t, err, ErrInvalidRequest, "%q", tail)
	}
}

func TestDynamoItemRejectLocalBatch(t *testing.T) {
	first := itemReceiptRequest([]byte(DynamoItemPrefix+"t|1|a\x00\x01"), 10, 20, 0, "a")
	second := itemReceiptRequest([]byte(DynamoItemPrefix+"t|1|b\x00\x01"), 10, 30, 0, "b")
	ordinary := onePhaseReq(10, 20, 0, []byte("ordinary"), []byte("x"))
	for _, batch := range [][]*pb.Request{{first, second}, {first, ordinary}, {ordinary, second}} {
		p := &fakeProposer{resp: &raftengine.ProposalResult{CommitIndex: 12}}
		_, err := NewTransactionWithProposer(p).Commit(t.Context(), batch)
		require.ErrorIs(t, err, ErrInvalidRequest)
		require.Zero(t, p.calls.Load())
	}
}

func TestDynamoItemIndexedDelete(t *testing.T) {
	ctx := t.Context()
	f := dynamoReceiptFixture(t)
	activateItemTestFSM(t, f)
	key := []byte(DynamoItemPrefix + "table|2|a\x00\x01")
	index := []byte(DynamoGSIPrefix + "table|2|idx|a")
	seed := itemReceiptRequest(key, 10, 20, 0, "v")
	seed.Mutations = append(seed.Mutations, &pb.Mutation{Op: pb.Op_PUT, Key: index, Value: key})
	require.NoError(t, applyItemAttempt(t, f, seed))
	req := itemReceiptRequest(key, 21, 30, 0, "")
	req.Mutations[1] = &pb.Mutation{Op: pb.Op_DEL, Key: key}
	req.Mutations = append(req.Mutations, &pb.Mutation{Op: pb.Op_DEL, Key: index})
	data, err := marshalDynamoItemFrame(req)
	require.NoError(t, err)
	decoded, err := DecodeDynamoItemRaftPayload(data)
	require.NoError(t, err)
	require.True(t, proto.Equal(req, decoded))
	require.NoError(t, applyItemAttempt(t, f, decoded))
	for _, k := range [][]byte{key, index} {
		_, err = f.store.GetAt(ctx, k, 20)
		require.NoError(t, err)
		_, err = f.store.GetAt(ctx, k, 30)
		require.ErrorIs(t, err, store.ErrKeyNotFound)
		ts, found, err := f.store.LatestCommitTS(ctx, k)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, uint64(30), ts)
	}
	meta, err := DecodeTxnMeta(req.Mutations[0].Value)
	require.NoError(t, err)
	match, err := txnReceiptAtKey(ctx, f.store, meta.AttemptID, 30, meta.attemptReceiptKey())
	require.NoError(t, err)
	require.True(t, match)
	req.Mutations[2].Key = []byte(DynamoGSIPrefix + "table|3|idx|a")
	_, err = marshalDynamoItemFrame(req)
	require.ErrorIs(t, err, ErrInvalidRequest)
}

func TestDynamoItemMigrationTombstonesSource(t *testing.T) {
	ctx := t.Context()
	fsm := dynamoReceiptFixture(t)
	activateItemTestFSM(t, fsm)
	source := []byte(DynamoItemPrefix + "table|1|a\x00\x01")
	target := []byte(DynamoItemPrefix + "table|2|a\x00\x01")
	require.NoError(t, applyItemAttempt(t, fsm, itemReceiptRequest(source, 10, 20, 0, "before")))
	migration := itemReceiptRequest(target, 21, 30, 0, "after")
	migration.Mutations = append(migration.Mutations, &pb.Mutation{Op: pb.Op_DEL, Key: source})
	require.NoError(t, applyItemAttempt(t, fsm, migration))
	prior, err := fsm.store.GetAt(ctx, source, 20)
	require.NoError(t, err)
	require.Equal(t, "before", string(prior))
	_, err = fsm.store.GetAt(ctx, source, 30)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	current, err := fsm.store.GetAt(ctx, target, 30)
	require.NoError(t, err)
	require.Equal(t, "after", string(current))
}

func TestDynamoItemPreviousCommitBounds(t *testing.T) {
	key := []byte(DynamoItemPrefix + "table|1|a\x00\x01")
	for _, prev := range []uint64{0, 9, 10, 11, 19, 20, 21} {
		req := itemReceiptRequest(key, 10, 20, prev, "v")
		want := prev == 0 || prev > 10 && prev < 20
		op := &OperationGroup[OP]{IsTxn: true, StartTS: 10, CommitTS: 20, PrevCommitTS: prev, PrimaryKey: key, TxnAttemptID: []byte("original-attempt"), DynamoItemReceipt: true, Elems: []*Elem[OP]{{Op: Put, Key: key, Value: []byte("v")}}}
		require.Equal(t, want, validItemAttemptOperation(op))
		_, stampErr := DecodeTxnMetaForLeaderStamp(req)
		raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(req)
		require.NoError(t, err)
		_, decodeErr := DecodeDynamoItemRaftPayload(append([]byte(raftengine.DynamoItemFrame), raw...))
		if want {
			require.NoError(t, stampErr)
			require.NoError(t, decodeErr)
		} else {
			require.ErrorIs(t, stampErr, ErrTxnInvalidMeta)
			require.ErrorIs(t, decodeErr, ErrInvalidRequest)
		}
	}
}
