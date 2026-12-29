package adapter

import (
	"context"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
)

type rawRangeTargets interface {
	ReadFenceTargetsForRange([]byte, []byte) []kv.ReadFenceTarget
}

type rawExactGroupVersion interface {
	CommittedVersionAtGroupWithReadFence(context.Context, []byte, uint64, uint64, uint64) (bool, error)
}

type rawExactVersion interface {
	CommittedVersionAtWithReadFence(context.Context, []byte, uint64, uint64) (bool, error)
}

// The server binds its store and wrapped coordinator once after applying options.
// Only interface support is stable. Leadership, routes and timestamps remain live.
type grpcReadPorts struct {
	groupRoutableCoordinator       kv.GroupRoutableCoordinator
	groupLeaderRoutableCoordinator kv.GroupLeaderRoutableCoordinator
	rangeTargets                   rawRangeTargets
	readFenceGetter                rawReadFenceGetter
	groupGetter                    rawGroupGetter
	groupCommitFloorReader         rawGroupCommitFloorReader
	exactGroupVersion              rawExactGroupVersion
	exactVersion                   rawExactVersion
	versionPresenceBatchReader     rawVersionPresenceBatchReader
	versionPresenceReader          rawVersionPresenceReader
	groupCommitTSReader            rawGroupCommitTSReader
	readFenceCommitTSReader        rawReadFenceCommitTSReader
	readFenceScanner               rawReadFenceScanner
	readFenceKeyScanner            rawReadFenceKeyScanner
	groupKeyScanner                rawGroupKeyScanner
	groupReverseScanner            rawGroupReverseScanner
	readFenceVersioner             rawReadFenceVersioner
	groupScanner                   rawGroupScanner
}

func resolveGRPCReadPorts(st store.MVCCStore, coord kv.Coordinator) grpcReadPorts {
	var ports grpcReadPorts
	ports.groupRoutableCoordinator, _ = coord.(kv.GroupRoutableCoordinator)
	ports.groupLeaderRoutableCoordinator, _ = coord.(kv.GroupLeaderRoutableCoordinator)
	ports.rangeTargets, _ = st.(rawRangeTargets)
	ports.readFenceGetter, _ = st.(rawReadFenceGetter)
	ports.groupGetter, _ = st.(rawGroupGetter)
	ports.groupCommitFloorReader, _ = st.(rawGroupCommitFloorReader)
	ports.exactGroupVersion, _ = st.(rawExactGroupVersion)
	ports.exactVersion, _ = st.(rawExactVersion)
	ports.versionPresenceBatchReader, _ = st.(rawVersionPresenceBatchReader)
	ports.versionPresenceReader, _ = st.(rawVersionPresenceReader)
	ports.groupCommitTSReader, _ = st.(rawGroupCommitTSReader)
	ports.readFenceCommitTSReader, _ = st.(rawReadFenceCommitTSReader)
	ports.readFenceScanner, _ = st.(rawReadFenceScanner)
	ports.readFenceKeyScanner, _ = st.(rawReadFenceKeyScanner)
	ports.groupKeyScanner, _ = st.(rawGroupKeyScanner)
	ports.groupReverseScanner, _ = st.(rawGroupReverseScanner)
	ports.readFenceVersioner, _ = st.(rawReadFenceVersioner)
	ports.groupScanner, _ = st.(rawGroupScanner)
	return ports
}
