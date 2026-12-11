package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type imageReceiptReader struct {
	store.RaftControlMetadataStore
	raw []byte
}

func (r imageReceiptReader) ReadRaftControlMetadata(context.Context, []byte) ([]byte, error) {
	return r.raw, nil
}

func TestRecoveredActivationRejectsForgedEntry(t *testing.T) {
	for _, mutate := range []string{"term", "digest"} {
		t.Run(mutate, func(t *testing.T) {
			st := guardedNewApplyStores()[0].new(t)
			command, prepared, proof := activationApplyFixture(t)
			metadata := activationMetadata(t, st)
			require.NoError(t, StagePreparedBootstrapActivation(t.Context(), metadata, proof.Identity, prepared))
			receipt := requireActivationReceipt(t, activationApply(t, activationFSM(t, st, proof.Identity, proof), command, 11))
			canonical := receipt.Entry
			if mutate == "term" {
				receipt.Entry.Term--
			} else {
				receipt.Entry.Digest[0] ^= 1
			}
			raw, err := raftbootstrap.EncodeActivationReceipt(receipt)
			require.NoError(t, err)
			require.ErrorIs(t, ValidateRecoveredActivationReceipt(t.Context(), imageReceiptReader{metadata, raw}, prepared, canonical.Index, canonical), raftbootstrap.ErrInconsistent)
		})
	}
}
