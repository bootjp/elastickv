package encryption

import (
	"bytes"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/client/pkg/v3/fileutil"
)

type MVCCResealPurpose uint8

const (
	MVCCResealMigration MVCCResealPurpose = iota + 1
	MVCCResealRestore
	MVCCResealExternalRestore
)

type MVCCResealTarget struct {
	Group, Replica uint64
	Lineage        [16]byte
	Purpose        MVCCResealPurpose
}

// MVCCResealGrant authorizes a dedicated writer previously allocated by the
// DEK's writer registry. Fingerprint names the key material, across aliases.
type MVCCResealGrant struct {
	Target      MVCCResealTarget
	Fingerprint [sha256.Size]byte
	Ledger      [16]byte
	Writer      uint16
	Signature   []byte
}

type mvccResealEpoch struct {
	Fingerprint [sha256.Size]byte
	Ledger      [16]byte
	Writer      uint16
	Last        uint16
	Tag         [sha256.Size]byte
}

type MVCCResealReservation struct {
	keyID  uint32
	nonces *DeterministicNonceFactory
}

func (r *MVCCResealReservation) KeyID() uint32 { return r.keyID }

func (r *MVCCResealReservation) Next() ([NonceSize]byte, error) { return r.nonces.Next() }

func (g MVCCResealGrant) SigningBytes() ([]byte, error) {
	g.Signature = nil
	body, err := json.Marshal(g)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return append([]byte("elastickv/mvcc/reseal-grant/v1\x00"), body...), nil
}

func (e mvccResealEpoch) tag(key [32]byte) ([32]byte, error) {
	e.Tag = [32]byte{}
	data, err := json.Marshal(e)
	if err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	mac := hmac.New(sha256.New, key[:])
	_, _ = mac.Write([]byte("elastickv/mvcc/reseal-epoch/v1\x00"))
	_, _ = mac.Write(data)
	return [32]byte(mac.Sum(nil)), nil
}

// ReserveMVCCResealEpoch consumes a fresh epoch in a preprovisioned external
// ledger. Every group using this DEK and dedicated writer must use the same
// ledger. A missing file is an error so ledger loss cannot reset the counter.
func ReserveMVCCResealEpoch(dir string, ledgerKey [32]byte, signingKey ed25519.PublicKey, ks *Keystore,
	keyID uint32, grant MVCCResealGrant, target MVCCResealTarget,
) (*MVCCResealReservation, error) {
	if err := verifyMVCCResealGrant(signingKey, ks, keyID, grant, target); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(dir) || ledgerKey == [32]byte{} {
		return nil, errors.New("MVCC resealing requires a preprovisioned epoch ledger")
	}
	path := mvccResealEpochPath(dir, grant)
	lock, err := fileutil.LockFile(path+".lock", os.O_RDWR|os.O_CREATE, sidecarFileMode)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer lock.Close()
	epoch, err := consumeMVCCResealEpoch(path, ledgerKey, grant)
	if err != nil {
		return nil, err
	}
	return &MVCCResealReservation{keyID: keyID, nonces: NewDeterministicNonceFactory(grant.Writer, epoch)}, nil
}

// ReserveMVCCResealEpoch verifies the grant against this cipher's key view
// without exposing the keystore or its DEKs to the reservation provider.
func (c *Cipher) ReserveMVCCResealEpoch(dir string, ledgerKey [32]byte, signingKey ed25519.PublicKey,
	keyID uint32, grant MVCCResealGrant, target MVCCResealTarget,
) (*MVCCResealReservation, error) {
	if c == nil || c.keystore == nil {
		return nil, errors.WithStack(ErrNilKeystore)
	}
	return ReserveMVCCResealEpoch(dir, ledgerKey, signingKey, c.keystore, keyID, grant, target)
}

func mvccResealEpochPath(dir string, grant MVCCResealGrant) string {
	return filepath.Join(dir, hex.EncodeToString(grant.Fingerprint[:])+"-"+strconv.FormatUint(uint64(grant.Writer), 10)+".json")
}

// ProvisionMVCCResealLedger installs the initial record for a newly allocated
// dedicated writer. The authority must use this only for a writer that has
// never issued an epoch for this DEK. Recovery and retries use Reserve.
func ProvisionMVCCResealLedger(dir string, ledgerKey [32]byte, signingKey ed25519.PublicKey, ks *Keystore,
	keyID uint32, grant MVCCResealGrant, target MVCCResealTarget,
) error {
	if err := verifyMVCCResealGrant(signingKey, ks, keyID, grant, target); err != nil {
		return err
	}
	if !filepath.IsAbs(dir) || ledgerKey == [32]byte{} {
		return errors.New("MVCC resealing requires a preprovisioned epoch ledger")
	}
	path := mvccResealEpochPath(dir, grant)
	lock, err := fileutil.LockFile(path+".lock", os.O_RDWR|os.O_CREATE, sidecarFileMode)
	if err != nil {
		return errors.WithStack(err)
	}
	defer lock.Close()
	current := mvccResealEpoch{Fingerprint: grant.Fingerprint, Ledger: grant.Ledger, Writer: grant.Writer}
	current.Tag, err = current.tag(ledgerKey)
	if err != nil {
		return err
	}
	data, err := json.Marshal(current)
	if err != nil {
		return errors.WithStack(err)
	}
	tmp := path + ".tmp"
	if err := writeTmpAndFsync(tmp, data); err != nil {
		return err
	}
	defer os.Remove(tmp)
	if err := os.Link(tmp, path); err != nil {
		return errors.WithStack(err)
	}
	return syncDir(dir)
}

func verifyMVCCResealGrant(key ed25519.PublicKey, ks *Keystore, keyID uint32, grant MVCCResealGrant, target MVCCResealTarget) error {
	if !matchesMVCCResealTarget(grant, target) || len(key) != ed25519.PublicKeySize {
		return errors.New("MVCC reseal grant does not authorize this replica and purpose")
	}
	dek, ok := ks.DEK(keyID)
	if !ok || sha256.Sum256(dek[:]) != grant.Fingerprint {
		return errors.New("MVCC reseal grant does not authorize this storage DEK")
	}
	payload, err := grant.SigningBytes()
	if err != nil {
		return err
	}
	if !ed25519.Verify(key, payload, grant.Signature) {
		return errors.New("MVCC reseal grant signature is invalid")
	}
	return nil
}

func matchesMVCCResealTarget(grant MVCCResealGrant, target MVCCResealTarget) bool {
	return target == grant.Target && target.Replica != 0 && target.Lineage != [16]byte{} &&
		(target.Purpose == MVCCResealMigration || target.Purpose == MVCCResealRestore ||
			target.Purpose == MVCCResealExternalRestore) && grant.Ledger != [16]byte{}
}

func consumeMVCCResealEpoch(path string, key [32]byte, grant MVCCResealGrant) (uint16, error) {
	current, err := readMVCCResealEpoch(path)
	if err != nil {
		return 0, err
	}
	tag, err := current.tag(key)
	if err != nil {
		return 0, err
	}
	if !hmac.Equal(tag[:], current.Tag[:]) || current.Fingerprint != grant.Fingerprint ||
		current.Ledger != grant.Ledger || current.Writer != grant.Writer {
		return 0, errors.New("MVCC reseal epoch ledger authentication failed")
	}
	if current.Last == math.MaxUint16 {
		return 0, errors.WithStack(ErrLocalEpochExhausted)
	}
	return persistNextMVCCResealEpoch(path, key, current)
}

func persistNextMVCCResealEpoch(path string, key [32]byte, current mvccResealEpoch) (uint16, error) {
	current.Last++
	tag, err := current.tag(key)
	if err != nil {
		return 0, err
	}
	current.Tag = tag
	data, err := json.Marshal(current)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if err := writeTmpAndFsync(path+".tmp", data); err != nil {
		return 0, err
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return 0, errors.WithStack(err)
	}
	if err := syncDir(filepath.Dir(path)); err != nil {
		return 0, err
	}
	return current.Last, nil
}

func readMVCCResealEpoch(path string) (mvccResealEpoch, error) {
	const ledgerSizeLimit = 4096
	var current mvccResealEpoch
	file, err := os.Open(path)
	if err != nil {
		return current, errors.WithStack(err)
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, ledgerSizeLimit+1))
	if err != nil {
		return current, errors.WithStack(err)
	}
	if len(raw) > ledgerSizeLimit {
		return current, errors.New("MVCC reseal epoch ledger exceeds size limit")
	}
	if err := json.Unmarshal(raw, &current); err != nil {
		return current, errors.WithStack(err)
	}
	normalized, err := json.Marshal(current)
	if err != nil {
		return current, errors.WithStack(err)
	}
	if !bytes.Equal(raw, normalized) {
		return current, errors.New("noncanonical MVCC reseal epoch ledger")
	}
	return current, nil
}
