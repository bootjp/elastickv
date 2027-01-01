"""Compare matched Go benchmarks. Run from the parent of baseline/ and candidate/."""
import json
from decimal import Decimal, InvalidOperation
import os
from pathlib import Path
import re
from statistics import median
import subprocess

ROUNDS = 5
BENCH = "^Benchmark(AsyncWALPublishVerifiedRead|MVCCWALResumePair|MVCCWALUncommitted42MiB|MVCCWALMultiSegmentResume)$"
EXPECTED = {
    "BenchmarkAsyncWALPublishVerifiedRead",
    "BenchmarkMVCCWALResumePair/full",
    "BenchmarkMVCCWALResumePair/resume",
    "BenchmarkMVCCWALUncommitted42MiB",
    "BenchmarkMVCCWALMultiSegmentResume/full",
    "BenchmarkMVCCWALMultiSegmentResume/resume",
}
# Require both relative and absolute movement to suppress timing and rounding noise.
LIMITS = {"ns/op": (Decimal("1.35"), 10), "B/op": (Decimal("1.25"), 64), "allocs/op": (Decimal("1.25"), 2)}


def limits_for(name):
    if name.startswith("BenchmarkMVCCWALMultiSegmentResume/"):
        return LIMITS | {"ms/readback": (Decimal("1.35"), 2)}
    return LIMITS


def parse(raw):
    rows = {}
    for line in raw.splitlines():
        if not line.startswith("Benchmark"):
            continue
        label, iterations, *fields = line.split()
        key = re.sub(r"-[0-9]+$", "", label)
        values = {}
        for value, unit in zip(fields[::2], fields[1::2], strict=True):
            if unit in values:
                raise ValueError(f"Duplicate unit: {unit}")
            try:
                number = Decimal(value)
            except InvalidOperation as exc:
                raise ValueError(line) from exc
            if not number.is_finite() or number < 0:
                raise ValueError(line)
            values[unit] = number
        if not limits_for(key).keys() <= values.keys():
            raise ValueError(line)
        if (key in rows or int(iterations) < 1 or values["ns/op"] <= 0
                or values.get("ms/readback", 1) <= 0):
            raise ValueError(line)
        rows[key] = values
    if rows.keys() != EXPECTED:
        raise ValueError(f"Unexpected benchmark set: {rows.keys()}")
    return rows


def compare(base, candidate):
    if len(base) != ROUNDS or len(candidate) != ROUNDS:
        raise ValueError("Missing samples")
    failed = False
    lines = ["| Benchmark | Metric | Base median | Candidate median | Result |",
             "|---|---|---:|---:|---|"]
    for name in sorted(EXPECTED):
        for unit, (factor, floor) in limits_for(name).items():
            old, new = ([row[name][unit] for row in samples] for samples in (base, candidate))
            a, b = median(old), median(new)
            def slower(x, y):
                return y > max(x * factor, x + floor)
            regression = slower(a, b) and sum(map(slower, old, new)) >= 4
            failed |= regression
            result = "REGRESSION" if regression else "ok"
            lines.append(f"| {name} | {unit} | {a:g} | {b:g} | {result} |")
    return failed, "\n".join(lines)


def main():
    out = Path("results").resolve()
    out.mkdir()  # Never mix partial evidence with a previous comparison.
    samples = {"baseline": [], "candidate": []}
    env = dict(os.environ, GOMAXPROCS="2")
    metadata = {"go": subprocess.check_output(["go", "version"], text=True).strip()}
    for side in samples:
        metadata[side] = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=side, text=True).strip()
        subprocess.run(["go", "test", "-c", "-o", str(out.parent / (side + ".test")),
                        "./internal/raftengine/etcd"], cwd=side, env=env, check=True)
    (out / "versions.json").write_text(json.dumps(metadata, indent=2))
    # A fast read publication alone cannot show whether an in-flight save blocks it.
    with (out / "blocked-save.txt").open("w") as log:
        subprocess.run([str(out.parent / "candidate.test"), "-test.v",
                        "-test.run=^TestAsyncWALReadDuringBlockedSave$", "-test.timeout=60s"],
                       cwd="candidate/internal/raftengine/etcd", stdout=log,
                       stderr=subprocess.STDOUT, check=True, env=env)
    if "--- PASS: TestAsyncWALReadDuringBlockedSave " not in (out / "blocked-save.txt").read_text():
        raise ValueError("Missing blocked-save read test")
    for i in range(ROUNDS):
        for side in list(samples)[::1 if i % 2 == 0 else -1]:
            path = out / f"{side}-{i}.txt"
            with path.open("w") as log:
                subprocess.run([str(out.parent / (side + ".test")), "-test.run=^$",
                                "-test.bench=" + BENCH, "-test.benchmem", "-test.benchtime=1s"],
                               cwd=Path(side) / "internal/raftengine/etcd", stdout=log,
                               stderr=subprocess.STDOUT, check=True, env=env)
            samples[side].append(parse(path.read_text()))
    failed, table = compare(samples["baseline"], samples["candidate"])
    report = (f"Base {metadata['baseline']} vs candidate {metadata['candidate']}\n\n"
              "Five paired samples. Fail if the median and at least four pairs exceed "
              "35% for time or 25% for allocations and the absolute noise floor.\n\n" + table)
    print(report)
    (out / "summary.md").write_text(report + "\n")
    if "GITHUB_STEP_SUMMARY" in env:
        with open(env["GITHUB_STEP_SUMMARY"], "a") as stream:
            print(report, file=stream)
    if failed:
        raise SystemExit("WAL performance regression")


if __name__ == "__main__":
    main()
