"""Compare public gRPC latency on two isolated three-voter server builds."""

import argparse
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import time

import api_latency_gate as gate

OPS = ("RawGet", "RawPut", "RawScanAt", "Get", "Put", "Scan")
INTERVAL_MS = 80
PROFILE = "mixed-reads-raw-put-and-separate-transactional-put"
TERM = re.compile(r"^elastickv_raft_term\{[^}]*\} (\d+)$", re.M)
OUTCOMES = {"PASS": 0, "REGRESSION": 1, "MEASUREMENT FAILED": 2}
SHA = re.compile(r"[0-9a-f]{40}")


def signal(row):
    return tuple(row[field] for field in ("phase", "role", "operation", "metric"))


class Probe:
    def __init__(self, binary):
        self.binary = binary

    def run(self, cluster, mode, label, leader, *args):
        log = cluster.output / f"{label}-probe.log"
        result = cluster.output / f"{label}.json"
        with log.open("wb") as stderr, result.open("wb") as stdout:
            outcome = subprocess.run(
                [str(self.binary), "-mode", mode, "-leader", cluster.address(leader, "raft"), *args],
                env=cluster.env, timeout=360, stdout=stdout, stderr=stderr, check=False,
            )
        if outcome.returncode:
            raise ValueError(f"{cluster.output.name} {label}: probe exited {outcome.returncode}; see {log.name}")
        return result

    def seed(self, cluster, leader):
        self.run(cluster, "seed", "grpc-seed", leader)

    def verify(self, cluster, leader, name, count, label):
        self.run(cluster, "verify", label, leader, "-phase", name, "-count", str(count))

    def verify_restart(self, cluster, voter, count):
        self.verify(cluster, voter, "one_follower_down", count, "grpc-restart-verification")

    def phase(self, cluster, leader, follower, name, count, interval_ms):
        if cluster.ready(f"{name}-before") != leader:
            raise ValueError(f"{name}: leader changed before measurement")
        output = self.run(cluster, "measure", name, leader,
                          "-follower", cluster.address(follower, "raft"), "-phase", name,
                          "-count", str(count), "-interval", f"{interval_ms}ms")
        rows = json.loads(output.read_bytes())
        gate.require_phase(rows, count, f"{cluster.output.name} {name}", OPS)
        for role, streams in rows.items():
            for op, samples in streams.items():
                for i, sample in enumerate(samples):
                    if (type(sample["sequence"]) is not int or sample["sequence"] != i
                            or type(sample["response_bytes"]) is not int or sample["response_bytes"] <= 0
                            or sample["scheduled_ns"] < sample["wire_ns"]):
                        raise ValueError(f"{name} {role} {op}: invalid sample {i}")
        if cluster.ready(name) != leader:
            raise ValueError(f"{name}: leader changed during measurement")
        for node in (leader, follower):
            before, after = (
                TERM.findall((cluster.output / f"{label}-node-{node+1}.prom").read_text())
                for label in (f"{name}-before", name)
            )
            if len(before) != 1 or before != after:
                raise ValueError(f"{name}: missing or changed Raft term on voter {node+1}")
        self.verify(cluster, leader, name, count, f"{name}-write-verification")
        return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--probe", type=Path, required=True)
    parser.add_argument("--base-sha", required=True)
    parser.add_argument("--candidate-sha", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seconds", type=int, default=24, choices=range(24, 121),
                        metavar="24..120")
    parser.add_argument("--server-uid", type=int)
    args = parser.parse_args()
    if any(not SHA.fullmatch(sha) for sha in (args.base_sha, args.candidate_sha)):
        parser.error("expected full commit SHAs")
    if args.server_uid is not None and (os.geteuid() != 0 or args.server_uid <= 0):
        parser.error("--server-uid requires a root driver and an unprivileged server UID")
    count = args.seconds * 1000 // INTERVAL_MS
    args.output.mkdir()
    binaries = {"baseline": args.baseline.resolve(strict=True),
                "candidate": args.candidate.resolve(strict=True)}
    probe = Probe(args.probe.resolve(strict=True))
    metadata = {
        "baseline_sha": args.base_sha, "candidate_sha": args.candidate_sha,
        "binaries": {side: gate.digest(binary) for side, binary in binaries.items()},
        "probe_sha256": gate.digest(probe.binary),
        "driver_sha256": gate.digest(Path(__file__)),
        "shared_driver_sha256": gate.digest(Path(gate.__file__)),
        "platform": platform.platform(), "cpus": os.cpu_count(),
        "phases": gate.PHASES, "operations": OPS, "roles": gate.ROLES, "rounds": gate.ROUNDS,
        "workload": PROFILE,
        "samples_per_api_and_role": count, "interval_ms": INTERVAL_MS,
        "ratio_percent": gate.LIMIT_PERCENT, "absolute_floors_ms": gate.FLOORS_MS,
        "run_id": os.getenv("GITHUB_RUN_ID"), "run_attempt": os.getenv("GITHUB_RUN_ATTEMPT"),
        "workflow_sha": os.getenv("GITHUB_WORKFLOW_SHA"), "server_uid": args.server_uid,
    }
    run = args.output / "run.json"
    run.write_text(json.dumps(metadata, indent=2))
    samples = {side: [] for side in binaries}
    started = time.monotonic()
    rows = []
    try:
        for i in range(gate.ROUNDS):
            for side in list(binaries)[::1 if i % 2 == 0 else -1]:
                location = args.output / f"pair-{i+1}-{side}"
                print(location.name, flush=True)
                samples[side].append(gate.trial(
                    binaries[side], location, count, INTERVAL_MS, gate.PHASES, args.server_uid,
                    seed_fixture=probe.seed, measure_phase=probe.phase, verify_restart=probe.verify_restart,
                ))
        rows = gate.comparison_rows(samples, count, gate.PHASES, OPS)
        verdict = "REGRESSION" if any(row["regression"] for row in rows) else "PASS"
        report = gate.format_rows(rows)
    except Exception as exc:
        verdict = "MEASUREMENT FAILED"
        report = f"{type(exc).__name__}: {exc}"
    elapsed = time.monotonic() - started
    (args.output / "summary.md").write_text(
        f"Base `{args.base_sha}` vs candidate `{args.candidate_sha}`\n\n"
        f"**{verdict}** ({elapsed:.1f}s)\n\n{report}\n"
    )
    rows_path = args.output / "rows.json"
    rows_path.write_text(json.dumps(rows, indent=2))
    (args.output / "verdict.json").write_text(json.dumps({
        "result": verdict, "elapsed_seconds": elapsed,
        "metadata_sha256": gate.digest(run), "rows_sha256": gate.digest(rows_path),
    }))
    print(verdict)
    return OUTCOMES[verdict]


if __name__ == "__main__":
    raise SystemExit(main())
