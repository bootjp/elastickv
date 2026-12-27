package store

import (
	"context"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
)

type MVCCResealEpochProvider func(context.Context, MVCCActivation, encryption.MVCCResealPurpose) (*encryption.MVCCResealReservation, error)

// WithMVCCResealEpochProvider supplies locally authorized, durable nonce
// reservations for encrypted snapshot tail writes.
func WithMVCCResealEpochProvider(reserve MVCCResealEpochProvider) PebbleStoreOption {
	return func(s *pebbleStore) { s.mvccResealEpoch = reserve }
}

type mvccResealSession struct {
	reservation *encryption.MVCCResealReservation
}

func (s *pebbleStore) beginMVCCReseal(ctx context.Context, a MVCCActivation, purpose encryption.MVCCResealPurpose) (*mvccResealSession, error) {
	if s.cipher == nil {
		return nil, nil
	}
	if s.mvccResealEpoch == nil {
		return nil, errors.New("MVCC snapshot replay requires a separately authorized encryption epoch")
	}
	reservation, err := s.mvccResealEpoch(ctx, a, purpose)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if reservation == nil || reservation.KeyID() == 0 {
		return nil, errors.New("MVCC snapshot replay requires an active reseal reservation")
	}
	return &mvccResealSession{reservation: reservation}, nil
}

func hasMVCCEnvelope(legacyKey []byte) bool {
	return !isPebbleMetaKey(legacyKey) || IsRaftControlMetadataKey(legacyKey)
}
