package kv

import (
	"bytes"
	"context"
	"crypto/sha256"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const txnAttemptIDSize = 16

// TxnAttemptReader fences a receipt lookup through the current owner of the
// primary key. A failed fence returns an error, never a negative proof.
type TxnAttemptReader interface {
	TxnAttemptCommitted(ctx context.Context, id []byte, commitTS uint64, primary []byte) (bool, error)
}

// TxnAttemptLatestReader fences a receipt lookup across every dispatch in a
// retry chain. Intermediate retries can no-op without writing at their own TS.
type TxnAttemptLatestReader interface {
	TxnAttemptCommittedLatest(ctx context.Context, id []byte, primary []byte) (bool, error)
}

var errTxnAttemptReceiptRead = errors.New("transaction attempt receipt cannot be verified locally")

func txnAttemptReceiptKey(primary []byte) []byte {
	digest := sha256.Sum256(txnAttemptReceiptIdentity(primary))
	return append([]byte(txnAttemptPrefix), digest[:]...)
}

const dynamoItemReceiptPrefix = store.DynamoItemReceiptPrefix

func (m TxnMeta) attemptReceiptKey() []byte {
	if !m.DynamoItemReceipt {
		return txnAttemptReceiptKey(m.PrimaryKey)
	}
	digest := sha256.Sum256(m.PrimaryKey)
	return append([]byte(dynamoItemReceiptPrefix), digest[:]...)
}

// Redis physical keys can contain a commit timestamp, entry ID, or cleanup
// fence. Bind receipts to the routed logical key so creation, recreation,
// and subsequent appends replace one another's receipt.
func txnAttemptReceiptIdentity(primary []byte) []byte {
	if key := store.ExtractLegacyListUserKeyFromDelta(primary); key != nil {
		return key
	}
	return normalizeRouteKey(primary)
}

// TxnAttemptReceiptMutation is appended after user mutations and committed
// atomically with them. It is also used by the local test coordinator.
func TxnAttemptReceiptMutation(id, primary []byte) (*store.KVPairMutation, error) {
	return TxnMeta{AttemptID: id, PrimaryKey: primary}.AttemptReceiptMutation()
}

// AttemptReceiptMutation binds the receipt to the metadata in the committed
// command. Neither the local binary version nor a subsequent activation can
// reclassify a V4 entry.
func (m TxnMeta) AttemptReceiptMutation() (*store.KVPairMutation, error) {
	if len(m.AttemptID) != txnAttemptIDSize || len(m.PrimaryKey) == 0 || (m.DynamoItemReceipt && !validDynamoItemMeta(m)) {
		return nil, errors.WithStack(ErrTxnInvalidMeta)
	}
	key := m.attemptReceiptKey()
	return &store.KVPairMutation{Op: store.OpTypePut, Key: key, Value: append(bytes.Clone(m.AttemptID), key[len(key)-sha256.Size:]...)}, nil
}

func txnAttemptReceiptAt(ctx context.Context, st store.MVCCStore, id []byte, commitTS uint64, primary []byte) (bool, error) {
	return txnReceiptAtKey(ctx, st, id, commitTS, txnAttemptReceiptKey(primary))
}

func txnReceiptAtKey(ctx context.Context, st store.MVCCStore, id []byte, commitTS uint64, key []byte) (bool, error) {
	if len(id) != txnAttemptIDSize || len(key) < sha256.Size {
		return false, errors.WithStack(ErrTxnInvalidMeta)
	}
	reader, ok := st.(store.ExactValueReader)
	if !ok {
		return false, errors.WithStack(errTxnAttemptReceiptRead)
	}
	value, found, err := reader.CommittedValueAt(ctx, key, commitTS)
	if err != nil {
		return false, errors.WithStack(errors.Join(errTxnAttemptReceiptRead, err))
	}
	if !found {
		return false, nil
	}
	if len(value) != txnAttemptIDSize+sha256.Size || !bytes.Equal(value[txnAttemptIDSize:], key[len(key)-sha256.Size:]) {
		return false, errors.WithStack(errTxnAttemptReceiptRead)
	}
	if !bytes.Equal(value[:txnAttemptIDSize], id) {
		return false, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	return true, nil
}

// txnAttemptReceiptLatest checks the newest receipt for a primary key. A
// retry may follow several ambiguous dispatches, so PrevCommitTS alone
// cannot identify the attempt that actually committed. A later successful
// write to the same primary replaces the receipt and makes an older retry
// outcome-unknown; it must never reapply against the newer state.
func txnAttemptReceiptLatest(ctx context.Context, st store.MVCCStore, id []byte, primary []byte) (bool, error) {
	if len(id) != txnAttemptIDSize {
		return false, errors.WithStack(ErrTxnInvalidMeta)
	}
	ts, found, err := st.LatestCommitTS(ctx, txnAttemptReceiptKey(primary))
	if err != nil {
		return false, errors.WithStack(errors.Join(errTxnAttemptReceiptRead, err))
	}
	if !found {
		return false, nil
	}
	valid, err := txnAttemptReceiptAt(ctx, st, id, ts, primary)
	if err != nil {
		return false, err
	}
	if !valid {
		return false, errors.WithStack(errTxnAttemptReceiptRead)
	}
	return true, nil
}

// A receipt predating this transaction's read cannot be its missing first
// attempt. Only a different attempt after StartTS makes the retry ambiguous.
func (m TxnMeta) receiptLatestForRetry(ctx context.Context, st store.MVCCStore, startTS uint64) (bool, error) {
	key := m.attemptReceiptKey()
	ts, found, err := st.LatestCommitTS(ctx, key)
	if err != nil {
		return false, errors.WithStack(errors.Join(errTxnAttemptReceiptRead, err))
	}
	if !found {
		return false, nil
	}
	valid, err := txnReceiptAtKey(ctx, st, m.AttemptID, ts, key)
	if errors.Is(err, ErrTransactionOutcomeUnknown) && ts <= startTS {
		return false, nil
	}
	if m.DynamoItemReceipt && !valid && err == nil {
		return false, errors.WithStack(errTxnAttemptReceiptRead)
	}
	return valid, err
}

// TxnAttemptCommitted verifies a one-phase receipt, never a matching user
// value. Routing wrappers fence their local reads before calling this helper.
func TxnAttemptCommitted(ctx context.Context, st store.MVCCStore, id []byte, commitTS uint64, primary []byte) (bool, error) {
	return txnAttemptReceiptAt(ctx, st, id, commitTS, primary)
}

func TxnAttemptCommittedLatest(ctx context.Context, st store.MVCCStore, id []byte, primary []byte) (bool, error) {
	return txnAttemptReceiptLatest(ctx, st, id, primary)
}
