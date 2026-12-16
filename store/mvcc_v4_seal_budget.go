package store

import (
	"context"
	"crypto/sha256"
	"encoding/binary"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/encoding/protowire"
)

// MigrationV4Seal fields 191..195 all have two-byte tags. Both counters
// can grow until the terminal page. The digests and range end have fixed
// lengths for this bracket, and protobuf omits an empty range end.
func v4SealReservationBytes(endBytes int) int {
	const tagBytes, digests, counters = 2, 2, 2
	size := digests*(tagBytes+protowire.SizeBytes(sha256.Size)) + counters*(tagBytes+binary.MaxVarintLen64)
	if endBytes > 0 {
		size += tagBytes + protowire.SizeBytes(endBytes)
	}
	return size
}

func (t *MigrationV4Transfer) consumeSealReservation(budget *v4ControlBudget, sealBytes int) error {
	key := t.job.key('r', 0)
	reserved, err := readV4Metadata(t.ctx, t.st, key)
	switch {
	case errors.Is(err, ErrKeyNotFound):
		// Brackets opened before reservations were introduced pay at seal.
		budget.add(len(key), sealBytes)
	case err != nil:
		return err
	default:
		if len(reserved) != v4SealReservationBytes(len(t.job.end)) || sealBytes > len(reserved) {
			return errV4Stream
		}
		// The seal and its reservation use equal-length keys and one slot.
		budget.remainingBytes += int64(len(reserved) - sealBytes)
		ctx := context.WithValue(t.ctx, v4MetadataScope{}, true)
		if err := t.st.DeleteRaftControlMetadata(ctx, key); err != nil {
			return errors.Wrap(err, "consume migration v4 seal reservation")
		}
	}
	return budget.stage(t.ctx, t.st)
}
