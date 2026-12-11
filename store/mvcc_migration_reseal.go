package store

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
)

type MVCCResealEpochProvider func(context.Context, MVCCActivation, encryption.MVCCResealPurpose) (*encryption.MVCCResealReservation, error)

// WithMVCCResealEpochProvider supplies locally authorized, durable nonce
// reservations before conversion opens a candidate for writes.
func WithMVCCResealEpochProvider(reserve MVCCResealEpochProvider) PebbleStoreOption {
	return func(s *pebbleStore) { s.mvccResealEpoch = reserve }
}

type mvccResealSession struct {
	store       *pebbleStore
	reservation *encryption.MVCCResealReservation
}

func (s *pebbleStore) beginMVCCReseal(ctx context.Context, a MVCCActivation, purpose encryption.MVCCResealPurpose) (*mvccResealSession, error) {
	if s.cipher == nil {
		return nil, nil
	}
	if s.mvccResealEpoch == nil {
		return nil, errors.New("MVCC conversion requires a separately authorized encryption epoch")
	}
	reservation, err := s.mvccResealEpoch(ctx, a, purpose)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if reservation == nil || reservation.KeyID() == 0 {
		return nil, errors.New("MVCC conversion requires an active reseal reservation")
	}
	return &mvccResealSession{store: s, reservation: reservation}, nil
}

func (r *mvccResealSession) encodeMigrationRow(dst, oldKey, value []byte) ([]byte, []byte, error) {
	if r == nil {
		next, err := encodeMigrationV2Row(dst, oldKey, value)
		return next, snapshotRetentionValue(oldKey, value), err
	}
	newKey, err := encodeMigrationV2PhysicalKey(dst, oldKey, isPebbleMetaKey(oldKey))
	if err != nil {
		return nil, nil, err
	}
	value, err = r.reseal(oldKey, oldKey, newKey, snapshotRetentionValue(oldKey, value))
	return newKey, value, err
}

func hasMVCCEnvelope(legacyKey []byte) bool {
	return !isPebbleMetaKey(legacyKey) || IsRaftControlMetadataKey(legacyKey)
}

func (r *mvccResealSession) reseal(legacyKey, oldKey, newKey, value []byte) ([]byte, error) {
	if !hasMVCCEnvelope(legacyKey) {
		return value, nil
	}
	sv, err := decodeValue(value)
	if err != nil {
		return nil, err
	}
	plain, _, err := r.store.decryptAuthenticatedForKey(oldKey, sv, sv.Value)
	if err != nil {
		return nil, err
	}
	if sv.EncState == encStateCleartext {
		return value, nil
	}
	env, err := encryption.DecodeEnvelope(sv.Value)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	env.Nonce, err = r.reservation.Next()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	env.KeyID = r.reservation.KeyID()
	aad := buildStorageAAD(env.Version, env.Flag, env.KeyID, value[:versionValueHeaderSize(sv.AdoptionEpoch)], newKey)
	env.Body, err = r.store.cipher.Encrypt(plain, aad, env.KeyID, env.Nonce[:])
	if err != nil {
		return nil, errors.WithStack(err)
	}
	body, err := env.Encode()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return encodeAdoptedValue(body, sv.Tombstone, sv.ExpireAt, sv.EncState, sv.AdoptionEpoch), nil
}

func (r *mvccResealSession) compare(oldKey, newKey, want, got []byte) error {
	if r == nil || !hasMVCCEnvelope(oldKey) {
		if !bytes.Equal(want, got) {
			return errors.New("v2 migration value differs from v1 source")
		}
		return nil
	}
	left, err := decodeValue(want)
	if err != nil {
		return err
	}
	right, err := decodeValue(got)
	if err != nil {
		return err
	}
	if !sameMVCCValueHeader(left, right) {
		return errors.New("v2 migration value header differs from v1 source")
	}
	first, firstFlags, err := r.store.decryptAuthenticatedForKey(oldKey, left, left.Value)
	if err != nil {
		return err
	}
	second, secondFlags, err := r.store.decryptAuthenticatedForKey(newKey, right, right.Value)
	if err != nil {
		return err
	}
	return verifyResealedMVCCPlaintext(first, second, firstFlags == secondFlags)
}

func verifyResealedMVCCPlaintext(first, second []byte, sameFlags bool) error {
	if !sameFlags || !bytes.Equal(first, second) {
		return errors.New("resealed MVCC value differs from its authenticated v1 value")
	}
	return nil
}

func sameMVCCValueHeader(left, right storedValue) bool {
	return left.Tombstone == right.Tombstone && left.ExpireAt == right.ExpireAt &&
		left.EncState == right.EncState && left.AdoptionEpoch == right.AdoptionEpoch
}
