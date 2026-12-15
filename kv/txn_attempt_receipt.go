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

func txnAttemptReceiptValue(id, primary []byte) []byte {
	digest := sha256.Sum256(txnAttemptReceiptIdentity(primary))
	return append(bytes.Clone(id), digest[:]...)
}

// Redis physical keys can contain a commit timestamp, entry ID, or cleanup
// fence. Bind receipts to the routed logical key so creation, recreation,
// and subsequent appends replace one another's receipt.
func txnAttemptReceiptIdentity(primary []byte) []byte {
	if key := store.ExtractLegacyListUserKeyFromDelta(primary); key != nil {
		return key
	}
	// DynamoDB routes all items in a table together, but an attempt belongs
	// to one item and generation. A table-wide receipt creates false OCC
	// conflicts and can make an unrelated retry outcome-unknown.
	if bytes.HasPrefix(primary, dynamoItemPrefixBytes) {
		return primary
	}
	return normalizeRouteKey(primary)
}

// TxnAttemptReceiptMutation is appended after user mutations and committed
// atomically with them. It is also used by the local test coordinator.
func TxnAttemptReceiptMutation(id, primary []byte) (*store.KVPairMutation, error) {
	if len(id) != txnAttemptIDSize || len(primary) == 0 {
		return nil, errors.WithStack(ErrTxnInvalidMeta)
	}
	return &store.KVPairMutation{Op: store.OpTypePut, Key: txnAttemptReceiptKey(primary), Value: txnAttemptReceiptValue(id, primary)}, nil
}

func txnAttemptReceiptAt(ctx context.Context, st store.MVCCStore, id []byte, commitTS uint64, primary []byte) (bool, error) {
	if len(id) != txnAttemptIDSize {
		return false, errors.WithStack(ErrTxnInvalidMeta)
	}
	reader, ok := st.(store.ExactValueReader)
	if !ok {
		return false, errors.WithStack(errTxnAttemptReceiptRead)
	}
	value, found, err := reader.CommittedValueAt(ctx, txnAttemptReceiptKey(primary), commitTS)
	if err != nil {
		return false, errors.WithStack(errors.Join(errTxnAttemptReceiptRead, err))
	}
	if !found {
		return false, nil
	}
	if len(value) != txnAttemptIDSize+sha256.Size || !bytes.Equal(value[txnAttemptIDSize:], txnAttemptReceiptKey(primary)[len(txnAttemptPrefix):]) {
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
func txnAttemptReceiptLatestForRetry(ctx context.Context, st store.MVCCStore, id []byte, startTS uint64, primary []byte) (bool, error) {
	ts, found, err := st.LatestCommitTS(ctx, txnAttemptReceiptKey(primary))
	if err != nil {
		return false, errors.WithStack(errors.Join(errTxnAttemptReceiptRead, err))
	}
	if !found {
		return false, nil
	}
	valid, err := txnAttemptReceiptAt(ctx, st, id, ts, primary)
	if errors.Is(err, ErrTransactionOutcomeUnknown) && ts <= startTS {
		return false, nil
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
