package etcd

import "context"

type privateLabWALConversion = WALJournalConversion

const (
	privateLabWALUpgrade  = WALJournalUpgrade
	privateLabWALRollback = WALJournalRollback
)

func convertPrivateLabMVCCWAL(ctx context.Context, cfg OpenConfig, provisionDir string, direction privateLabWALConversion) error {
	return convertOfflineWAL(ctx, cfg, provisionDir, direction, nil)
}

func (j *mvccWALJournal) convertOwnedPrivateLabWAL(ctx context.Context, owner *RaftDirectoryOwnership, identity *WALIdentity, target uint8) error {
	return j.convertOwnedWAL(ctx, owner, identity, target)
}
