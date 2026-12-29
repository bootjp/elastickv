"""Compare two standalone servers over their public loopback APIs."""
import concurrent.futures
import http.client
import json
import os
from pathlib import Path
import signal
import socket
from statistics import median
import subprocess
import tempfile
import threading
import time

ROUNDS = 5
COUNT = 500
OPS = ("GET", "SET", "GetItem", "PutItem")
FLOORS_MS = {50: 1, 95: 1, 99: 3}
HISTORY_KEYS = 512
HISTORY_BYTES = 32 * 1024
HOST = "127.0.0.1"


def dynamo(conn, op, **kwargs):
    headers = {"Content-Type": "application/x-amz-json-1.0",
               "X-Amz-Target": "DynamoDB_20120810." + op}
    conn.request("POST", "/", json.dumps(dict(TableName="latency", **kwargs)), headers)
    response = conn.getresponse()
    body = response.read()
    if response.status != 200:
        raise RuntimeError((op, response.status, body[:300]))
    return json.loads(body or b"{}")


def exercise(write, read, start, prefix):
    # Update a small working set, checking the preceding write to a different key.
    values = {}
    times = {"write": [], "read": []}
    for i in range(-64, COUNT):
        if i == 0:
            start.wait(timeout=180)
        key = str(i % 32)
        # Distinguish stale reads from the previous phase without growing the payload.
        value = prefix + str(i) + "x" * 255
        other = str((i - 1) % 32) if values else key
        before = time.perf_counter_ns()
        write(key, value)
        sent = time.perf_counter_ns()
        actual = read(other)
        end = time.perf_counter_ns()
        values[key] = value
        if actual != values[other]:
            raise ValueError("Incorrect readback")
        if i >= 0:
            times["write"].append(sent - before)
            times["read"].append(end - sent)
    # The timed reads trail writes by one iteration. Verify the tail outside timing.
    if read(key) != values[key]:
        raise ValueError("Incorrect final readback")
    return times


def seed_history(write, read):
    def value(i):
        return str(i).ljust(HISTORY_BYTES, "x")

    for i in range(HISTORY_KEYS):
        write(f"history:{i}", value(i))
    for i in (0, HISTORY_KEYS - 1):
        if read(f"history:{i}") != value(i):
            raise ValueError("Incorrect history readback")


def redis_client(start):
    with socket.create_connection((HOST, 16379), timeout=10) as sock, sock.makefile("rb") as stream:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

        def request(*args):
            wire = f"*{len(args)}\r\n" + "".join(f"${len(s)}\r\n{s}\r\n" for s in args)
            sock.sendall(wire.encode("ascii"))
            return stream.readline(4096)

        def write(key, value):
            if request("SET", key, value) != b"+OK\r\n":
                raise ValueError("SET failed")

        def read(key):
            header = request("GET", key)
            if not header.startswith(b"$") or not 0 <= int(header[1:]) <= HISTORY_BYTES:
                raise ValueError("Invalid GET response")
            value = stream.read(int(header[1:]))
            if stream.read(2) != b"\r\n":
                raise ValueError("Incomplete GET response")
            return value.decode("ascii")

        fresh = exercise(write, read, start, "F")
        start.wait(timeout=180)
        seed_history(write, read)
        start.wait(timeout=180)
        result = exercise(write, read, start, "P")
        return ({"SET": fresh["write"], "GET": fresh["read"]},
                {"SET": result["write"], "GET": result["read"]})


def dynamo_client(start):
    conn = http.client.HTTPConnection(HOST, 18000, timeout=10)
    try:
        dynamo(conn, "CreateTable", BillingMode="PAY_PER_REQUEST",
               AttributeDefinitions=[dict(AttributeName="id", AttributeType="S")],
               KeySchema=[dict(AttributeName="id", KeyType="HASH")])

        def write(key, value):
            dynamo(conn, "PutItem", Item={"id": {"S": key}, "value": {"S": value}})

        def read(key):
            item = dynamo(conn, "GetItem", Key={"id": {"S": key}}, ConsistentRead=True)
            if item["Item"]["id"] != {"S": key}:
                raise ValueError("Incorrect DynamoDB primary key")
            return item["Item"]["value"]["S"]

        fresh = exercise(write, read, start, "F")
        start.wait(timeout=180)
        start.wait(timeout=180)
        result = exercise(write, read, start, "P")
        return ({"PutItem": fresh["write"], "GetItem": fresh["read"]},
                {"PutItem": result["write"], "GetItem": result["read"]})
    finally:
        conn.close()


def trial(binary, log):
    with tempfile.TemporaryDirectory() as root, log.open("wb") as output:
        args = [str(binary.resolve()), "--raftId=n1", "--raftBootstrap", "--pprofAddress=",
                "--raftDataDir=data", "--address=127.0.0.1:15051", "--redisAddress=127.0.0.1:16379",
                "--dynamoAddress=127.0.0.1:18000", "--healthAddress=127.0.0.1:18081",
                "--metricsAddress=127.0.0.1:19090"]
        server = subprocess.Popen(args, cwd=root, stdout=output, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 45
            while server.poll() is None and time.monotonic() < deadline:
                conn = http.client.HTTPConnection(HOST, 18081, timeout=1)
                try:
                    conn.request("GET", "/readyz")
                    if conn.getresponse().status == 200:
                        break
                except OSError:
                    pass
                finally:
                    conn.close()
                time.sleep(0.1)
            else:
                raise RuntimeError(f"Server not ready, inspect {log}")
            start = threading.Barrier(2)
            with concurrent.futures.ThreadPoolExecutor(2) as pool:
                redis = pool.submit(redis_client, start)
                dynamodb = pool.submit(dynamo_client, start)
                try:
                    concurrent.futures.wait([redis, dynamodb], return_when=concurrent.futures.FIRST_EXCEPTION)
                    for client in (redis, dynamodb):
                        if client.done():
                            client.result()
                    a, b = redis.result(), dynamodb.result()
                    return {"fresh": a[0] | b[0], "populated": a[1] | b[1]}
                finally:
                    start.abort()
        finally:
            stop_server(server, log)


def stop_server(server, log):
    if server.poll() is not None:
        raise RuntimeError(f"Server exited before shutdown ({server.returncode}), inspect {log}")
    server.terminate()
    try:
        code = server.wait(timeout=10)
    except subprocess.TimeoutExpired:
        server.kill()
        server.wait()
        raise
    if code not in (0, -signal.SIGTERM):
        raise RuntimeError(f"Server failed during shutdown ({code}), inspect {log}")


def compare(base, candidate):
    for runs in (base, candidate):
        if len(runs) != ROUNDS or any(set(r) != set(OPS) for r in runs):
            raise ValueError("Missing runs or APIs")
        for run in runs:
            for row in run.values():
                if len(row) != COUNT or any(type(v) is not int or v <= 0 for v in row):
                    raise ValueError("Invalid client samples")
    lines = ["| API | Percentile | Base ms | Candidate ms | Slower pairs | Result |",
             "|---|---|---:|---:|---:|---|"]
    failed = False
    for op in OPS:
        for p, floor in FLOORS_MS.items():
            rank = (COUNT * p + 99) // 100 - 1
            a, b = ([sorted(r[op])[rank] for r in runs] for runs in (base, candidate))

            def slower(x, y):
                return 100 * y > 135 * x and y - x > floor * 1_000_000

            count = sum(map(slower, a, b))
            regression = count >= 4 and slower(median(a), median(b))
            failed |= regression
            result = "REGRESSION" if regression else "ok"
            lines.append(f"| {op} | p{p} | {median(a)/1e6:.3f} | {median(b)/1e6:.3f} | {count}/5 | {result} |")
    return failed, "\n".join(lines)


def compare_phases(samples):
    failed = False
    table = ""
    for phase in ("fresh", "populated"):
        regression, rows = compare([r[phase] for r in samples["baseline"]],
                                   [r[phase] for r in samples["candidate"]])
        failed |= regression
        table += f"### {phase}\n\n{rows}\n\n"
    return failed, table


def main():
    out = Path("results").resolve()
    out.mkdir()  # Never mix partial evidence with a previous comparison.
    samples = {"baseline": [], "candidate": []}
    versions = {"go": subprocess.check_output(["go", "version"], text=True).strip()}
    for side in samples:
        versions[side] = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=side, text=True).strip()
        subprocess.run(["go", "build", "-o", str(out.parent / (side + ".server")), "."],
                       cwd=side, check=True)
    (out / "versions.json").write_text(json.dumps(versions, indent=2))
    for i in range(ROUNDS):
        for side in list(samples)[::1 if i % 2 == 0 else -1]:
            print(f"Pair {i+1} {side}", flush=True)
            raw = trial(Path(side + ".server"), out / f"{side}-{i}.log")
            (out / f"{side}-{i}.ns.json").write_text(json.dumps(raw))
            samples[side].append(raw)
    failed, table = compare_phases(samples)
    report = f"Base {versions['baseline']} vs candidate {versions['candidate']}\n\n" + table
    print(report)
    (out / "summary.md").write_text(report + "\n")
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as stream:
            print(report, file=stream)
    if failed:
        raise SystemExit("API latency regression")


if __name__ == "__main__":
    main()
