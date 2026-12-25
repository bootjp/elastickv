package adapter

import (
	"log/slog"

	"github.com/bootjp/elastickv/internal/fskeys"
)

type DistributionFilesystemObserver interface {
	ObserveFilePinnedHotspot(reason string)
}

const DistributionFilePinnedHotspotSplitBoundary = "split_boundary"

func WithDistributionFilesystemObserver(observer DistributionFilesystemObserver) DistributionServerOption {
	return WithDistributionBoundaryObserver(func(splitKey []byte) {
		if observer == nil || !fskeys.IsChunkRouteDomainKey(splitKey) {
			return
		}
		observer.ObserveFilePinnedHotspot(DistributionFilePinnedHotspotSplitBoundary)
		if homeSlot, inode, ok := fskeys.ChunkRoutePartsFromKey(splitKey); ok {
			slog.Warn("filesystem file-pinned hotspot rejected split",
				"reason", DistributionFilePinnedHotspotSplitBoundary,
				"home_slot", homeSlot,
				"inode", inode,
			)
		}
	})
}
