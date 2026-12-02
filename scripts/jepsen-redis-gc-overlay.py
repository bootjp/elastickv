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


overlay("kv/compactor.go", [
    ("defaultFSMCompactorInterval        = 5 * time.Minute",
     "defaultFSMCompactorInterval        = 2 * time.Second"),
    ("defaultFSMCompactorRetentionWindow = 30 * time.Minute",
     "defaultFSMCompactorRetentionWindow = 3 * time.Second"),
    ("defaultFSMCompactorLeaderCooldown  = 30 * time.Minute",
     "defaultFSMCompactorLeaderCooldown  = 2 * time.Second"),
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
                slog.InfoContext(ctx, "Jepsen Redis fence physically reclaimed", "key", string(key))
                break
            }
        }
    }
    return nil"""),
])
(output / "overlay.json").write_text(json.dumps({"Replace": replacements}))
