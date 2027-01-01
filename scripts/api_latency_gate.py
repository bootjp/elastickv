"""Paired latency measurements against fresh, three-process Raft clusters."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import hashlib
import http.client
import json
import os
from pathlib import Path
import platform
import re
import signal
import socket
from statistics import median
import subprocess
import tempfile
import time

from api_latency import HOST, dynamo

ROUNDS = 3
COUNT = 300
RATE = 25
HISTORY_KEYS = 1152
HISTORY_BYTES = 64 * 1024
TIMEOUT = 5
ROLES = ("leader", "follower")
OPS = ("PutItem", "GetItem", "SMEMBERS")
PHASES = ("healthy", "one_follower_down")
# Relative and absolute thresholds must both be breached in at least two pairs.
FLOORS_MS = {95: 10, 99: 20}
LIMIT_PERCENT = 150
READ_VALUE = "read-fixture"
SET_MEMBERS = frozenset(f"member:{i:02}" for i in range(64))
ENDPOINTS = ("raft", "redis", "dynamo", "health", "metrics")
LEADER = re.compile(r'^elastickv_raft_leader_identity\{[^}]*leader_address="([^"]+)"[^}]*\} 1$', re.M)
VOTERS = re.compile(r'^elastickv_raft_members\{[^}]*\} 3$', re.M)
APPLIED = re.compile(r'^elastickv_raft_applied_index\{[^}]*\} ([\d.e+]+)$', re.M)
NANOSECONDS = 1_000_000_000


class Redis:
    def __init__(self, port):
        self.port = port

    def __enter__(self):
        self.sock = socket.create_connection((HOST, self.port), timeout=TIMEOUT)
        self.stream = self.sock.makefile("rb")
        return self

    def __exit__(self, *_):
        self.stream.close()
        self.sock.close()

    def request(self, *args):
        wire = f"*{len(args)}\r\n" + "".join(f"${len(s)}\r\n{s}\r\n" for s in args)
        self.sock.sendall(wire.encode("ascii"))
        header = self.stream.readline(4096)
        if not header.endswith(b"\r\n") or header.startswith(b"-"):
            raise ValueError(f"{args[0]}: {header[:200]!r}")
        return header

    def members(self):
        if self.request("SMEMBERS", "latency:set") != b"*64\r\n":
            raise ValueError("SMEMBERS returned the wrong cardinality")
        items = set()
        for _ in SET_MEMBERS:
            header = self.stream.readline(32)
            if not re.fullmatch(rb"\$[1-9][0-9]?\r\n", header):
                raise ValueError("Invalid SMEMBERS item")
            item = self.stream.read(int(header[1:]) + 2)
            if not item.endswith(b"\r\n"):
                raise ValueError("Incomplete SMEMBERS item")
            items.add(item.decode("ascii")[:-2])
        if items != SET_MEMBERS:
            raise ValueError("Incorrect SMEMBERS readback")


def fetch(port, path):
    with closing(http.client.HTTPConnection(HOST, port, timeout=1)) as conn:
        conn.request("GET", path)
        response = conn.getresponse()
        result = response.read()
        if response.status != 200:
            raise OSError(f"{path}: HTTP {response.status}")
        return result.decode()


def allocate_ports():
    with ExitStack() as stack:
        ports = []
        for _ in range(3):
            node = {}
            for endpoint in ENDPOINTS:
                sock = stack.enter_context(socket.socket())
                sock.bind((HOST, 0))
                node[endpoint] = sock.getsockname()[1]
            ports.append(node)
        return ports


class Cluster:
    def __init__(self, binary, root, output, ports, server_uid):
        self.binary = binary
        self.root = root
        self.output = output
        self.ports = ports
        self.nodes = {}
        self.credentials = {}
        if server_uid is not None:
            os.chown(root, server_uid, server_uid)
            self.credentials = dict(user=server_uid, group=server_uid, extra_groups=[])
        self.env = {"PATH": os.defpath, "GOMAXPROCS": "2",
                    "AWS_EC2_METADATA_DISABLED": "true",
                    "ELASTICKV_RAFT_SNAPSHOT_COUNT": "1000000"}

    def address(self, node, endpoint):
        return f"{HOST}:{self.ports[node][endpoint]}"

    def launch(self, node):
        peers = [self.address(i, "raft") for i in range(3)]
        args = [str(self.binary), f"--raftId=n{node + 1}", f"--address={peers[node]}",
                f"--raftDataDir={self.root / str(node)}", "--pprofAddress=",
                "--raftBootstrapMembers=" + ",".join(f"n{i+1}={peer}" for i, peer in enumerate(peers))]
        for endpoint in ("redis", "dynamo", "health", "metrics"):
            args.append(f"--{endpoint}Address={self.address(node, endpoint)}")
        for endpoint in ("redis", "dynamo"):
            args.append(f"--raft{endpoint.capitalize()}Map=" + ",".join(
                f"{peer}={self.address(i, endpoint)}" for i, peer in enumerate(peers)))
        with (self.output / f"node-{node + 1}.log").open("ab") as log:
            self.nodes[node] = subprocess.Popen(
                args, cwd=self.root, env=self.env, stdout=log, stderr=subprocess.STDOUT,
                **self.credentials)

    def active(self):
        for node, process in self.nodes.items():
            if process.poll() is not None:
                raise RuntimeError(f"node {node + 1} exited {process.returncode}")

    def stop(self, node):
        process = self.nodes.pop(node)
        if process.poll() is not None:
            raise RuntimeError(f"node {node + 1} exited {process.returncode} before shutdown")
        # The data directory is disposable. Avoid waiting for graceful
        # cluster shutdown after the other voters have stopped.
        process.kill()
        code = process.wait(timeout=8)
        if code != -signal.SIGKILL:
            raise RuntimeError(f"node {node + 1} exited {code} during shutdown")

    def close(self):
        errors = []
        for node in list(self.nodes):
            try:
                self.stop(node)
            except (RuntimeError, subprocess.TimeoutExpired) as exc:
                errors.append(str(exc))
        if errors:
            raise RuntimeError("; ".join(errors))

    def ready(self, label, catch_up=None):
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            self.active()
            try:
                for node in self.nodes:
                    fetch(self.ports[node]["health"], "/readyz")
                metrics = {node: fetch(self.ports[node]["metrics"], "/metrics") for node in self.nodes}
            except (OSError, http.client.HTTPException):
                time.sleep(0.2)
                continue
            if catch_up is not None:
                voter, index = catch_up
                applied = APPLIED.findall(metrics[voter])
                if len(applied) != 1 or float(applied[0]) < index:
                    time.sleep(0.2)
                    continue
            if all(VOTERS.search(page) for page in metrics.values()):
                known = [LEADER.findall(page) for page in metrics.values()]
                for node in self.nodes:
                    if all(leaders == [self.address(node, "raft")] for leaders in known):
                        for i, page in metrics.items():
                            (self.output / f"{label}-node-{i+1}.prom").write_text(page)
                        return node
            time.sleep(0.2)
        raise RuntimeError(f"{label}: timed out waiting for ready voters, leader agreement or apply progress")

    def require_retained_wal(self):
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            self.active()
            segments = {
                str(node + 1): {str(path.relative_to(self.root / str(node))): path.stat().st_size
                                for path in sorted((self.root / str(node)).rglob("*.wal"))}
                for node in self.nodes
            }
            if all(len(files) >= 2 and all(files.values()) for files in segments.values()):
                return segments
            time.sleep(0.1)
        raise RuntimeError(f"Expected two retained WAL segments per voter, saw {segments}")


def put(conn, key, value):
    dynamo(conn, "PutItem", Item={"id": {"S": key}, "value": {"S": value}})


def get(conn, key, value):
    reply = dynamo(conn, "GetItem", Key={"id": {"S": key}}, ConsistentRead=True)
    if reply.get("Item") != {"id": {"S": key}, "value": {"S": value}}:
        raise ValueError(f"Incorrect GetItem readback for {key}")


def seed(cluster, leader):
    ports = cluster.ports[leader]
    with closing(http.client.HTTPConnection(HOST, ports["dynamo"], timeout=TIMEOUT)) as conn:
        dynamo(conn, "CreateTable", BillingMode="PAY_PER_REQUEST",
               AttributeDefinitions=[dict(AttributeName="id", AttributeType="S")],
               KeySchema=[dict(AttributeName="id", KeyType="HASH")])
        put(conn, "fixture", READ_VALUE)
    with Redis(ports["redis"]) as redis:
        if redis.request("SADD", "latency:set", *sorted(SET_MEMBERS)) != b":64\r\n":
            raise ValueError("Could not seed Redis set")
        value = "x" * HISTORY_BYTES
        for i in range(HISTORY_KEYS):
            if redis.request("SET", f"history:{i}", value) != b"+OK\r\n":
                raise ValueError(f"Could not seed history key {i}")


def run_worker(port, op, prefix, start, count, rate):
    samples = []
    with ExitStack() as stack:
        if op == "SMEMBERS":
            client = stack.enter_context(Redis(port))
        else:
            client = stack.enter_context(closing(http.client.HTTPConnection(HOST, port, timeout=TIMEOUT)))
            client.connect()
        for i in range(count):
            due = start + i * NANOSECONDS // rate
            remaining = (due - time.monotonic_ns()) / NANOSECONDS
            if remaining > 0:
                time.sleep(remaining)
            sent = time.monotonic_ns()
            if sent > start + (count / rate + TIMEOUT) * NANOSECONDS:
                break  # Partial streams fail validation and remain in the artifact.
            error = None
            try:
                if op == "PutItem":
                    put(client, f"{prefix}:{i}", f"{i:08d}" + "x" * 255)
                elif op == "GetItem":
                    get(client, "fixture", READ_VALUE)
                else:
                    client.members()
            except (OSError, http.client.HTTPException, RuntimeError, ValueError) as exc:
                error = f"{type(exc).__name__}: {str(exc)[:240]}"
            end = time.monotonic_ns()
            samples.append({"wire_ns": end - sent, "scheduled_ns": end - due, "error": error})
            if error:
                break  # A timed-out connection has no safe request boundary for the next sample.
    return samples


def require_phase(roles, count, location, ops_expected=OPS):
    if set(roles) != set(ROLES):
        raise ValueError(f"{location}: missing roles")
    for role, ops in roles.items():
        if set(ops) != set(ops_expected):
            raise ValueError(f"{location} {role}: missing APIs")
        for op, values in ops.items():
            context = f"{location} {role} {op}"
            errors = Counter(v["error"] for v in values if v["error"] is not None)
            if errors:
                raise ValueError(f"{context}: request error {dict(errors)!r}")
            if len(values) != count or any(
                type(v[key]) is not int or v[key] <= 0
                for v in values for key in ("wire_ns", "scheduled_ns")
            ):
                raise ValueError(f"{context}: incomplete or invalid samples ({len(values)}/{count})")


def phase(cluster, leader, follower, name, count, rate):
    start = time.monotonic_ns() + NANOSECONDS // 2
    samples = {role: {} for role in ROLES}
    path = cluster.output / f"{name}.json"
    with ThreadPoolExecutor(max_workers=len(OPS) * len(ROLES)) as pool:
        jobs = {}
        for role, node in zip(ROLES, (leader, follower), strict=True):
            ports = cluster.ports[node]
            for op in OPS:
                port = ports["redis" if op == "SMEMBERS" else "dynamo"]
                prefix = f"{name}:{role}"
                jobs[role, op] = pool.submit(run_worker, port, op, prefix, start, count, rate)
        for (role, op), job in jobs.items():
            samples[role][op] = job.result()
            path.write_text(json.dumps(samples))
    require_phase(samples, count, f"{cluster.output.name} {name}")
    second_leader = cluster.ready(name)
    if leader != second_leader:
        raise RuntimeError(f"{name}: leader changed during the timed phase")
    for role, node in zip(ROLES, (leader, follower), strict=True):
        with closing(http.client.HTTPConnection(HOST, cluster.ports[node]["dynamo"],
                                                 timeout=TIMEOUT)) as conn:
            get(conn, f"{name}:{role}:{count-1}", f"{count-1:08d}" + "x" * 255)
    return samples


def verify_recovered(cluster, spare, count):
    with closing(http.client.HTTPConnection(HOST, cluster.ports[spare]["dynamo"],
                                             timeout=TIMEOUT)) as conn:
        get(conn, f"one_follower_down:leader:{count-1}", f"{count-1:08d}" + "x" * 255)


def trial(binary, output, count, rate, phases, server_uid=None, *,
          seed_fixture=seed, measure_phase=phase, verify_restart=verify_recovered):
    output.mkdir()
    with tempfile.TemporaryDirectory() as root:
        cluster = Cluster(binary, Path(root), output, allocate_ports(), server_uid)
        try:
            for node in range(3):
                cluster.launch(node)
            leader = cluster.ready("initial")
            seed_fixture(cluster, leader)
            segments = cluster.require_retained_wal()
            follower, spare = [i for i in range(3) if i != leader]
            (output / "fixture.json").write_text(json.dumps({
                "ports": cluster.ports, "leader": leader + 1, "follower": follower + 1,
                "spare": spare + 1, "segments": segments, "server_env": cluster.env,
            }, indent=2))
            samples = {"healthy": measure_phase(cluster, leader, follower, "healthy", count, rate)}
            if "one_follower_down" in phases:
                cluster.stop(spare)
                samples["one_follower_down"] = measure_phase(
                    cluster, leader, follower, "one_follower_down", count, rate)
                before_restart = (output / f"one_follower_down-node-{leader+1}.prom").read_text()
                applied, = APPLIED.findall(before_restart)
                recovery_start = time.monotonic()
                cluster.launch(spare)
                recovered = cluster.ready("recovered", catch_up=(spare, float(applied)))
                verify_restart(cluster, spare, count)
                (output / "recovery.json").write_text(json.dumps({
                    "recovery_seconds": time.monotonic() - recovery_start, "leader": recovered + 1,
                }))
            return samples
        finally:
            cluster.close()


def comparison_rows(samples, count, phases, ops=OPS, *, successful_only=False):
    for side in ("baseline", "candidate"):
        if len(samples[side]) != ROUNDS or any(set(run) != set(phases) for run in samples[side]):
            raise ValueError(f"{side}: missing pairs or phases")
        for i, run in enumerate(samples[side], 1):
            for name, roles in run.items():
                require_phase(roles, count, f"{side} pair {i} {name}", ops)
    rows = []
    for name in phases:
        for role in ROLES:
            for op in ops:
                for key in ("wire_ns", "scheduled_ns"):
                    ranked = [[sorted(v[key] for v in r[name][role][op]
                                      if not successful_only or v["outcome"] == "ok") for r in samples[side]]
                              for side in ("baseline", "candidate")]
                    if not all(row for side in ranked for row in side):
                        raise ValueError(f"{name} {role} {op}: no successful latency samples")
                    for p, floor in FLOORS_MS.items():
                        a, b = ([row[(len(row) * p + 99) // 100 - 1] for row in side] for side in ranked)
                        hits = sum(100 * y > LIMIT_PERCENT * x and y - x > floor * 1_000_000
                                   for x, y in zip(a, b, strict=True))
                        metric = "wire" if key == "wire_ns" else "scheduled"
                        rows.append({
                            "phase": name, "role": role, "operation": op, "metric": f"{metric} p{p}",
                            "baseline_ms": median(a) / 1e6, "candidate_ms": median(b) / 1e6,
                            "breached_pairs": hits, "regression": hits >= 2,
                        })
    return rows


def format_rows(rows):
    lines = ["| Phase | Endpoint | API | Metric | Base ms | Candidate ms | Breached pairs | Result |",
             "|---|---|---|---|---:|---:|---:|---|"]
    for r in rows:
        result = "REGRESSION" if r["regression"] else "ok"
        lines.append(f"| {r['phase']} | {r['role']} | {r['operation']} | {r['metric']} | "
                     f"{r['baseline_ms']:.3f} | {r['candidate_ms']:.3f} | {r['breached_pairs']}/{ROUNDS} | {result} |")
    return "\n".join(lines)


def compare(samples, count, phases):
    rows = comparison_rows(samples, count, phases)
    return any(row["regression"] for row in rows), format_rows(rows)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--base-sha", required=True)
    parser.add_argument("--candidate-sha", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seconds", type=int, help="Local soak duration per phase (minimum 12s)")
    parser.add_argument("--healthy-only", action="store_true", help="Local diagnostic")
    parser.add_argument("--server-uid", type=int, help="Run server children under an unprivileged UID")
    args = parser.parse_args()
    if any(not re.fullmatch(r"[0-9a-f]{40}", sha) for sha in (args.base_sha, args.candidate_sha)):
        parser.error("expected full commit SHAs")
    if args.server_uid is not None and (os.geteuid() != 0 or args.server_uid <= 0):
        parser.error("--server-uid requires a root driver and an unprivileged server UID")
    count = COUNT if args.seconds is None else args.seconds * RATE
    if count < COUNT:
        parser.error(f"expected at least {COUNT} samples per API and role")
    phases = PHASES[:1] if args.healthy_only else PHASES
    args.output.mkdir()
    binaries = {"baseline": args.baseline.resolve(strict=True), "candidate": args.candidate.resolve(strict=True)}
    metadata = {
        "baseline_sha": args.base_sha, "candidate_sha": args.candidate_sha,
        "binaries": {side: digest(binary) for side, binary in binaries.items()},
        "platform": platform.platform(), "cpus": os.cpu_count(), "rounds": ROUNDS, "phases": phases,
        "samples_per_api_and_role": count, "rate_per_api_and_role": RATE,
        "history_keys": HISTORY_KEYS, "history_bytes_per_key": HISTORY_BYTES,
        "timeout_seconds": TIMEOUT, "ratio_percent": LIMIT_PERCENT, "absolute_floors_ms": FLOORS_MS,
        "run_id": os.getenv("GITHUB_RUN_ID"), "run_attempt": os.getenv("GITHUB_RUN_ATTEMPT"),
        "workflow_sha": os.getenv("GITHUB_WORKFLOW_SHA"), "server_uid": args.server_uid,
        "driver_sha256": digest(Path(__file__)),
    }
    (args.output / "run.json").write_text(json.dumps(metadata, indent=2))
    samples = {side: [] for side in binaries}
    started = time.monotonic()
    title = f"Base `{args.base_sha}` vs candidate `{args.candidate_sha}`"
    try:
        for i in range(ROUNDS):
            for side in list(binaries)[::1 if i % 2 == 0 else -1]:
                location = args.output / f"pair-{i+1}-{side}"
                print(location.name, flush=True)
                samples[side].append(trial(binaries[side], location, count, RATE, phases, args.server_uid))
        failed, table = compare(samples, count, phases)
        verdict = "REGRESSION" if failed else "PASS"
    except Exception as exc:
        failed = True
        verdict = "MEASUREMENT FAILED"
        table = f"{type(exc).__name__}: {exc}"
    report = f"{title}\n\n**{verdict}** ({time.monotonic() - started:.1f}s)\n\n{table}\n"
    (args.output / "summary.md").write_text(report)
    (args.output / "verdict.json").write_text(json.dumps({
        "result": verdict, "elapsed_seconds": time.monotonic() - started,
        "metadata_sha256": digest(args.output / "run.json"),
    }))
    # Server responses and logs go into artifacts only, outside the workflow command stream.
    print(verdict)
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
