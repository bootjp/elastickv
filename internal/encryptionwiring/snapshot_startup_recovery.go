package encryptionwiring

import (
	"context"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/noderuntime"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/cockroachdb/errors"
)

func recoverSelectedSnapshotEncryption(raftDir, raftID, provisionDir string, groups []noderuntime.GroupSpec, multi bool,
	sidecarPath string, kek encryption.KEKUnwrapper,
) error {
	multi = noderuntime.EffectiveMultiDataDirs(groups, multi)
	replica := raftengine.DeriveNodeID(raftID)
	for _, group := range noderuntime.DataGroupIDs(groups) {
		dir := noderuntime.GroupDataDir(raftDir, raftID, group, multi)
		if err := etcd.RecoverSelectedSnapshotEncryption(context.Background(), dir, provisionDir, group, replica, sidecarPath, kek); err != nil {
			return errors.Wrapf(err, "group %d", group)
		}
	}
	return nil
}
