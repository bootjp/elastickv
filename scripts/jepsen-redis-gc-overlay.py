#!/usr/bin/env python3
"""Keep test-only MVCC timing and physical-reclaim observations out of the server."""

import json
import sys
from pathlib import Path

root, output = map(lambda arg: Path(arg).resolve(), sys.argv[1:])
output.mkdir()
replacements = {}


def overlay(name, edits):
    source = root / name
    contents = source.read_text()
    for old, new in edits:
        if contents.count(old) != 1:
            raise SystemExit(f"Redis GC fixture anchor changed in {source}: {old}")
        contents = contents.replace(old, new, 1)
    changed = output / source.name
    changed.write_text(contents)
    replacements[str(source)] = str(changed)


# Keep the fixture's compaction schedule independent of the runner's PSI.
# Pebble backpressure and the retention and Raft safety checks still apply.
overlay("internal/server/background.go", [
    ("kv.WithFSMCompactorActiveTimestampTracker(readTracker),",
     """kv.WithFSMCompactorActiveTimestampTracker(readTracker),
            kv.WithFSMCompactorInterval(2 * time.Second),
            kv.WithFSMCompactorRetentionWindow(8 * time.Second),"""),
    ("\t\t\tkv.WithFSMCompactorLinuxPressure(),\n", ""),
])
overlay("kv/redis_fence_gc_worker.go", [
    ("var physicalCursor []byte", "var physicalCursor []byte\n\tvar activationObserved bool"),
    ("return runRedisFenceGCStep(ctx, group, &physicalCursor, catalogGroupID)",
     """err := runRedisFenceGCStep(store.JepsenRedisFenceGCContext(ctx, groupID), group, &physicalCursor, catalogGroupID)
        if !activationObserved {
            if reader, ok := group.Store.(store.RedisFenceGCStateReader); ok {
                if progress, err := reader.RedisFenceGCProgress(ctx); err == nil && progress.Sequence > 0 {
                    slog.InfoContext(ctx, "Jepsen Redis fence GC activated", "group_id", groupID)
                    activationObserved = true
                }
            }
        }
        return err"""),
])
overlay("store/redis_fence_gc.go", [
    ('\t"math"\n', '\t"math"\n\t"log/slog"\n'),
    ("""\tfor _, candidate := range candidates {
\t\tif candidate.CommitTS > min(retainedTS, progress.ReadFloor) {""",
     """var reclaimed [][]byte
    for _, candidate := range candidates {
        before := batch.Len()
        if candidate.CommitTS > min(retainedTS, progress.ReadFloor) {"""),
    ("""return err
\t\t}
\t}
\tif batch.Empty() {
\t\treturn nil
\t}
\treturn errors.WithStack(batch.Commit(pebble.Sync))""",
     """return err
        }
        if batch.Len() > before {
            reclaimed = append(reclaimed, candidate.Key)
        }
    }
    if batch.Empty() {
        return nil
    }
    if err := batch.Commit(pebble.Sync); err != nil {
        return errors.WithStack(err)
    }
    for _, raw := range reclaimed {
        for _, prefix := range RedisFencePrefixes() {
            if key, ok := bytes.CutPrefix(raw, []byte(prefix)); ok {
                slog.InfoContext(ctx, "Jepsen Redis fence physically reclaimed", "group_id", ctx.Value(jepsenRedisGCGroupKey{}), "key", string(key))
                break
            }
        }
    }
    return nil"""),
])
with (output / "redis_fence_gc.go").open("a") as source:
    source.write("""
type jepsenRedisGCGroupKey struct{}

func JepsenRedisFenceGCContext(ctx context.Context, groupID uint64) context.Context {
    return context.WithValue(ctx, jepsenRedisGCGroupKey{}, groupID)
}
""")
(output / "overlay.json").write_text(json.dumps({"Replace": replacements}))
