package server

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const mvccResealConfigEnv = "ELASTICKV_MVCC_RESEAL_CONFIG"

type mvccResealConfig struct {
	LedgerDir       string
	LedgerKey       [32]byte
	GrantSigner     []byte
	ReservedWriters []uint16
	Grants          []mvccResealGrant
}

type mvccResealGrant struct {
	KeyID uint32
	Grant encryption.MVCCResealGrant
}

func loadMVCCResealConfig(path, raftDir, raftID string) (*mvccResealConfig, error) {
	if path == "" {
		return nil, nil
	}
	if err := requireExternalMVCCResealPath(path, raftDir); err != nil {
		return nil, err
	}
	config, err := readMVCCResealConfig(path)
	if err != nil {
		return nil, err
	}
	if err := config.validate(raftDir, raftengine.DeriveNodeID(raftID)); err != nil {
		return nil, err
	}
	return config, nil
}

func readMVCCResealConfig(path string) (*mvccResealConfig, error) {
	f, err := atomicdir.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Size() > maxMVCCActivationArtifactBytes {
		return nil, errors.New("MVCC reseal config must be a private regular file")
	}
	var config mvccResealConfig
	if err := json.NewDecoder(io.LimitReader(f, maxMVCCActivationArtifactBytes)).Decode(&config); err != nil {
		return nil, errors.WithStack(err)
	}
	return &config, nil
}

func (c mvccResealConfig) validate(raftDir string, replica uint64) error {
	if slices.Contains(c.ReservedWriters, encryption.NodeID16(replica)) {
		return errors.New("local normal writer ID is reserved for MVCC resealing")
	}
	if len(c.Grants) == 0 {
		return nil
	}
	if len(c.GrantSigner) != ed25519.PublicKeySize || c.LedgerKey == [32]byte{} {
		return errors.New("MVCC resealing requires its independently provisioned grant signer and ledger")
	}
	if err := requireExternalMVCCResealPath(c.LedgerDir, raftDir); err != nil {
		return err
	}
	for _, grant := range c.Grants {
		if grant.KeyID == 0 || grant.Grant.Target.Replica != replica || !slices.Contains(c.ReservedWriters, grant.Grant.Writer) {
			return errors.New("MVCC reseal grant does not use an allocated writer for this replica")
		}
	}
	return nil
}

func requireExternalMVCCResealPath(path, raftDir string) error {
	if !filepath.IsAbs(path) {
		return errors.New("MVCC reseal material requires an absolute external path")
	}
	root, err := filepath.Abs(raftDir)
	if err != nil {
		return errors.WithStack(err)
	}
	if resolved, err := filepath.EvalSymlinks(root); err == nil {
		root = resolved
	} else if !os.IsNotExist(err) {
		return errors.WithStack(err)
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return errors.WithStack(err)
	}
	rel, err := filepath.Rel(root, resolved)
	if err != nil {
		return errors.WithStack(err)
	}
	if rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return errors.New("MVCC reseal material must stay outside the Raft data tree")
	}
	return nil
}

func (c mvccResealConfig) provider(keys *encryption.Keystore, replica, group uint64) store.MVCCResealEpochProvider {
	return func(ctx context.Context, activation store.MVCCActivation, purpose encryption.MVCCResealPurpose) (*encryption.MVCCResealReservation, error) {
		target := encryption.MVCCResealTarget{Replica: replica, Group: group, Lineage: activation.Lineage, Purpose: purpose}
		grant, err := c.grantFor(ctx, activation, target, 0)
		if err != nil {
			return nil, err
		}
		reservation, err := encryption.ReserveMVCCResealEpoch(c.LedgerDir, c.LedgerKey, c.GrantSigner, keys, grant.KeyID, grant.Grant, target)
		return reservation, errors.WithStack(err)
	}
}

func (c mvccResealConfig) snapshotTailProvider(replica, group uint64) store.MVCCSnapshotTailResealEpochProvider {
	return func(ctx context.Context, activation store.MVCCActivation, cipher *encryption.Cipher, keyID uint32) (*encryption.MVCCResealReservation, error) {
		target := encryption.MVCCResealTarget{Replica: replica, Group: group, Lineage: activation.Lineage, Purpose: encryption.MVCCResealRestore}
		grant, err := c.grantFor(ctx, activation, target, keyID)
		if err != nil {
			return nil, err
		}
		reservation, err := cipher.ReserveMVCCResealEpoch(c.LedgerDir, c.LedgerKey, c.GrantSigner, grant.KeyID, grant.Grant, target)
		return reservation, errors.WithStack(err)
	}
}

func (c mvccResealConfig) grantFor(ctx context.Context, activation store.MVCCActivation, target encryption.MVCCResealTarget, keyID uint32) (mvccResealGrant, error) {
	if err := ctx.Err(); err != nil {
		return mvccResealGrant{}, errors.WithStack(err)
	}
	// An external snapshot may come from another Raft group. A grant
	// explicitly binds the destination group and the source lineage, so
	// the source group is not used as the authorization target.
	if activation.Group != target.Group && target.Purpose != encryption.MVCCResealExternalRestore {
		return mvccResealGrant{}, errors.New("MVCC reseal activation identifies a different Raft group")
	}
	match := slices.IndexFunc(c.Grants, func(g mvccResealGrant) bool {
		return g.Grant.Target == target && (keyID == 0 || g.KeyID == keyID)
	})
	if match < 0 {
		return mvccResealGrant{}, errors.New("no signed MVCC reseal grant for the verified activation and requested operation")
	}
	return c.Grants[match], nil
}

func (c mvccResealConfig) verifyOldRegistrations(sidecarPath string, registry encryption.WriterRegistryStore) error {
	if sidecarPath == "" || len(c.ReservedWriters) == 0 {
		return nil
	}
	sidecar, err := encryption.ReadSidecar(sidecarPath)
	if os.IsNotExist(errors.UnwrapAll(err)) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	for keyID := range sidecar.Keys {
		id, err := strconv.ParseUint(keyID, 10, 32)
		if err != nil {
			return errors.WithStack(err)
		}
		for _, writer := range c.ReservedWriters {
			if _, exists, err := registry.GetRegistryRow(encryption.RegistryKey(uint32(id), writer)); exists || err != nil {
				return errors.Join(errors.New("reserved MVCC writer overlaps an existing encryption registration"), err)
			}
		}
	}
	return nil
}
