"""Compare immutable Protobuf trees using a trusted Buf FILE policy."""

import argparse
import json
import os
import pathlib
import subprocess
import tempfile


def write_workspace(directory, sources):
    modules = []
    has_primary_module = any(path.startswith("proto/") for path in sources)
    if has_primary_module:
        modules.append({"path": "proto"})
    if not sources or any(not path.startswith("proto/") for path in sources):
        root_module = {"path": "."}
        if has_primary_module:
            root_module["excludes"] = ["proto"]
        modules.append(root_module)
    directory.mkdir()
    for path, data in sources.items():
        relative = pathlib.PurePosixPath(path)
        if (
            relative.is_absolute()
            or ".." in relative.parts
            or relative.as_posix() != path
        ):
            raise ValueError("Invalid Protobuf source path")
        target = directory / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    (directory / "buf.yaml").write_text(
        json.dumps({"version": "v2", "modules": modules, "breaking": {"use": ["FILE"]}})
    )


def breaking_changes(baseline, candidate):
    if not baseline:
        if not candidate:
            return []
        # Compile the first schema even though it has no prior contracts.
        baseline = candidate
    if not candidate:
        # Buf needs a non-empty candidate. Choose a distinct path so it
        # reports every baseline schema as removed.
        marker = "_empty.proto"
        while marker in baseline or "proto/" + marker in baseline:
            marker = "_" + marker
        candidate = {marker: b'syntax = "proto3";\n'}
    with tempfile.TemporaryDirectory(prefix="protobuf-compatibility-") as work:
        root = pathlib.Path(work)
        write_workspace(root / "baseline", baseline)
        write_workspace(root / "candidate", candidate)
        result = subprocess.run(
            [
                "buf",
                "breaking",
                "candidate",
                "--against",
                "baseline",
                "--disable-symlinks",
                "--error-format=json",
            ],
            cwd=root,
            env={**os.environ, "XDG_CACHE_HOME": str(root / "cache")},
            capture_output=True,
            text=True,
            timeout=30,
        )
    if result.returncode == 0:
        return []
    try:
        violations = [
            json.loads(line)
            for line in (*result.stdout.splitlines(), *result.stderr.splitlines())
        ]
        if (
            result.returncode == 100
            and violations
            and all(row.get("type") and row.get("message") for row in violations)
        ):
            return sorted(
                (
                    row.get("path", "protobuf").split("/", 1)[-1],
                    row["type"],
                    row["message"],
                )
                for row in violations
            )
    except (ValueError, AttributeError):
        pass
    raise ValueError(
        "Buf could not complete the Protobuf check: "
        + (
            result.stderr or result.stdout or f"exit status {result.returncode}"
        ).strip()[:4096]
    )


def git_schemas(revision):
    commit = subprocess.check_output(
        ["git", "rev-parse", "--verify", "--end-of-options", revision + "^{commit}"],
        text=True,
    ).strip()
    entries = subprocess.check_output(
        ["git", "ls-tree", "-rz", commit], text=True
    ).split("\0")
    sources = {}
    for entry in filter(None, entries):
        metadata, path = entry.split("\t", 1)
        if path.endswith(".proto"):
            mode, kind, blob = metadata.split()
            if mode not in ("100644", "100755") or kind != "blob":
                raise ValueError("Unsupported Protobuf source mode: " + path)
            sources[path] = subprocess.check_output(["git", "cat-file", "blob", blob])
    return sources


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline")
    parser.add_argument("candidate")
    args = parser.parse_args()
    violations = breaking_changes(
        git_schemas(args.baseline), git_schemas(args.candidate)
    )
    for path, rule, message in violations:
        print(f"{path}: {rule}: {message}")
    raise SystemExit(bool(violations))
