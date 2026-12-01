package kv

import (
	"context"
	"log/slog"

	"github.com/bootjp/elastickv/internal/rawtrace"
)

func traceRawReadFloor(ctx context.Context, groupID, readIndex, floorTS uint64) {
	if !rawtrace.Enabled() {
		return
	}
	slog.WarnContext(ctx, "raw read floor trace",
		slog.Uint64("group_id", groupID),
		slog.Uint64("read_index", readIndex),
		slog.Uint64("floor_ts", floorTS),
	)
}
