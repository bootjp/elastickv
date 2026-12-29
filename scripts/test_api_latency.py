import json
from contextlib import chdir
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, BrokenBarrierError, Event
import unittest
from unittest.mock import call as invocation, Mock, patch

import api_latency as api


def samples():
    return [{op: [2_000_000] * api.COUNT for op in api.OPS} for _ in range(api.ROUNDS)]


class TestLatency(unittest.TestCase):
    def test_each_percentile_in_isolation(self):
        for p, rank, floor in [(50, 250, 1), (95, 475, 1), (99, 495, 3)]:
            for delta in [0, 1]:
                base, candidate = samples(), samples()
                for a, b in zip(base, candidate):
                    a["GET"][rank:] = [9_000_000] * (500 - rank)
                    b["GET"] = a["GET"].copy()
                    b["GET"][rank - 1] += floor * 1_000_000 + delta
                failed, report = api.compare(base, candidate)
                self.assertEqual(failed, bool(delta))
                self.assertEqual(report.count("REGRESSION"), delta)
                if delta:
                    self.assertIn(f"GET | p{p} |", next(row for row in report.splitlines()
                                                      if "REGRESSION" in row))

    def test_median_budget_with_four_slow_pairs(self):
        # The two small pairs and two large pairs always qualify.
        # Only the middle candidate changes, controlling the median.
        for p, floor in ((50, 1), (95, 1), (99, 3)):
            for baseline, limit in ((2, 2 + floor), (100, 135)):
                for delta in (-1, 0, 1):
                    with self.subTest(p=p, baseline=baseline, delta=delta):
                        base, candidate = samples(), samples()
                        middle = limit * 1_000_000 + delta
                        for run, ms in zip(base, [1, 1, baseline, baseline, baseline]):
                            run["GET"] = [ms * 1_000_000] * 500
                        small = (1 + floor) * 1_000_000 + 1
                        for run, ns in zip(candidate, [small, small, middle, 200_000_000, 200_000_000]):
                            run["GET"] = [ns] * 500
                        _, report = api.compare(base, candidate)
                        row = next(line for line in report.splitlines() if f"| GET | p{p} |" in line)
                        self.assertIn("REGRESSION" if delta > 0 else "4/5 | ok", row)

    def test_preserve_pairing(self):
        def rounds(latencies):
            rows = samples()
            for row, ms in zip(rows, latencies):
                row["GET"] = [ms * 1_000_000] * 500
            return rows

        base = rounds([1, 1, 1, 10, 10])
        candidate = [4, 4, 4, 15, 1]
        failed, report = api.compare(base, rounds(candidate))
        self.assertTrue(failed)
        self.assertIn("GET | p50 | 1.000 | 4.000 | 4/5 | REGRESSION", report)
        self.assertFalse(api.compare(base, rounds(sorted(candidate)))[0])

    def test_rejected_history_write(self):
        with patch.object(api.socket, "create_connection") as connect, patch.object(api, "exercise") as exercise:
            sock = connect.return_value.__enter__.return_value
            stream = sock.makefile.return_value.__enter__.return_value
            stream.readline.side_effect = [b"+OK\r\n"] * 256 + [b"-ERR rejected\r\n"]
            with self.assertRaisesRegex(ValueError, "SET failed"):
                api.redis_client(Barrier(1))
            self.assertIn(b"history:256", sock.sendall.call_args.args[0])
            exercise.assert_called_once()

    def test_unsorted_baseline(self):
        base, candidate = samples(), samples()
        for a, b in zip(base, candidate):
            a["GET"][:6] = [8_000_000] * 6
            b["GET"] = [8_000_000] * 500
        _, report = api.compare(base, candidate)
        self.assertIn("GET | p99 | 8.000 | 8.000 | 0/5 | ok", report)

    def test_missing_rounds(self):
        for n in (4, 6):
            runs = (samples() * 2)[:n]
            for pair in [(runs, samples()), (samples(), runs), (runs, runs)]:
                with self.assertRaises(ValueError):
                    api.compare(*pair)

    def test_each_api_tail_latency(self):
        for op in ("GET", "SET", "GetItem", "PutItem"):
            runs = samples()
            for run in runs[:3]:
                run[op][-6:] = [10_000_000] * 6
            self.assertFalse(api.compare(samples(), runs)[0])
            runs[3][op][-6:] = [10_000_000] * 6
            failed, report = api.compare(samples(), runs)
            self.assertTrue(failed)
            self.assertEqual(report.count("REGRESSION"), 1)
            self.assertIn(f"{op} | p99 | 2.000 | 10.000 | 4/5 | REGRESSION", report)

    def test_noise_and_invalid_data(self):
        runs = samples()
        runs[0]["GET"].pop()
        with self.assertRaises(ValueError):
            api.compare(samples(), runs)
        runs = samples()
        for row in runs:
            row["SET"] = [2_900_000] * api.COUNT
        self.assertFalse(api.compare(samples(), runs)[0])
        runs[0]["SET"][0] = 0
        with self.assertRaises(ValueError):
            api.compare(samples(), runs)

    def test_history(self):
        data = {}
        api.seed_history(data.__setitem__, data.__getitem__)
        self.assertEqual(set(data), {f"history:{i}" for i in range(512)})
        self.assertEqual(len(set(data.values())), 512)
        for source, target in (("history:0", "history:511"), ("history:511", "history:0")):
            with self.subTest(source=source), self.assertRaisesRegex(ValueError, "Incorrect history readback"):
                api.seed_history(data.__setitem__, lambda k: data[target if k == source else k])
        self.assertTrue(all(len(v) == 32768 for v in data.values()))
        with self.assertRaises(ValueError):
            api.seed_history(data.__setitem__, lambda key: "wrong")

    def test_either_phase_can_fail(self):
        for phase in ("fresh", "populated"):
            runs = {side: [{"fresh": a, "populated": b} for a, b in zip(samples(), samples())]
                    for side in ("baseline", "candidate")}
            self.assertFalse(api.compare_phases(runs)[0])
            for run in runs["candidate"]:
                run[phase]["GetItem"] = [8_000_000] * api.COUNT
            failed, report = api.compare_phases(runs)
            self.assertTrue(failed)
            marked = [block for block in report.split("### ") if "REGRESSION" in block]
            self.assertEqual(len(marked), 1)
            self.assertTrue(marked[0].startswith(phase))

    def test_stale_final_read_after_history(self):
        data = {}
        start = Barrier(1)
        api.exercise(data.__setitem__, data.get, start, "F")
        fresh = data.copy()
        api.seed_history(data.__setitem__, data.get)
        last = str((api.COUNT - 1) % 32)
        writes = 0

        def drop_last(key, value):
            nonlocal writes
            writes += 1
            if writes < 64 + api.COUNT:
                data[key] = value
            else:
                self.assertEqual(key, last)

        def stale_tail(key):
            if writes == 64 + api.COUNT and key == last:
                return fresh[key]
            return data[key]

        with self.assertRaisesRegex(ValueError, "final readback"):
            api.exercise(drop_last, stale_tail, start, "P")
        self.assertNotEqual(data[last], fresh[last])
        api.exercise(data.__setitem__, data.get, start, "P")
        self.assertNotEqual(data[last], fresh[last])
        self.assertEqual(len(data[last]), len(fresh[last]))

    def test_measured_intervals(self):
        data = {}
        now = 0
        writes = 0

        def write(key, value):
            nonlocal now, writes
            writes += 1
            now += writes
            data[key] = value

        def read(key):
            nonlocal now
            now += 1000 + writes
            return data[key]

        start = Mock()
        start.wait.side_effect = lambda timeout: self.assertEqual(writes, 64)
        with patch.object(api.time, "perf_counter_ns", side_effect=lambda: now):
            times = api.exercise(write, read, start, "F")
        start.wait.assert_called_once()
        self.assertEqual(times["write"], list(range(65, 565)))
        self.assertEqual(times["read"], list(range(1065, 1565)))

    def test_trial_never_starts_clients_on_unready_server(self):
        with TemporaryDirectory() as tmp, patch.object(api.subprocess, "Popen") as server, \
                patch.object(api.http.client, "HTTPConnection") as conn, \
                patch.object(api.time, "monotonic", side_effect=[0, 0, 44, 45]), \
                patch.object(api.time, "sleep"), patch.object(api, "redis_client") as redis, \
                patch.object(api, "dynamo_client") as dynamo:
            server.return_value.poll.return_value = None
            server.return_value.wait.return_value = 0
            conn.return_value.getresponse.return_value.status = 503
            with self.assertRaisesRegex(RuntimeError, "Server not ready"):
                api.trial(Path("server"), Path(tmp) / "server.log")
            self.assertEqual(conn.return_value.request.call_count, 2)
            self.assertEqual(conn.return_value.close.call_count, 2)
            redis.assert_not_called()
            dynamo.assert_not_called()
            server.return_value.terminate.assert_called_once()
            server.return_value.wait.assert_called_once_with(timeout=10)

    def test_trial_aborts_waiting_peer_on_either_failure(self):
        for failing, waiting in (("redis_client", "dynamo_client"), ("dynamo_client", "redis_client")):
            entered, released = Event(), Event()

            def wait(barrier):
                entered.set()
                try:
                    barrier.wait()
                except BrokenBarrierError:
                    released.set()
                    raise

            def fail(barrier):
                self.assertTrue(entered.wait(timeout=5))
                raise ValueError("client failed")

            with self.subTest(failing=failing), TemporaryDirectory() as tmp, \
                    patch.object(api.subprocess, "Popen") as server, \
                    patch.object(api.http.client, "HTTPConnection") as conn, \
                    patch.object(api, failing, fail), patch.object(api, waiting, wait):
                server.return_value.poll.return_value = None
                server.return_value.wait.return_value = 0
                conn.return_value.getresponse.return_value.status = 200
                # A bounded fallback prevents a broken driver from blocking the suite.
                barrier = Barrier(2, timeout=5)
                original_abort = barrier.abort

                def abort_before_timeout():
                    self.assertFalse(barrier.broken)
                    original_abort()

                with patch.object(api.threading, "Barrier", return_value=barrier), \
                        patch.object(barrier, "abort", side_effect=abort_before_timeout) as abort, \
                        self.assertRaisesRegex(ValueError, "client failed"):
                    api.trial(Path("server"), Path(tmp) / "server.log")
                abort.assert_called_once()
                self.assertTrue(released.is_set())
                server.return_value.terminate.assert_called_once()

    def test_stop_server_escalates_and_propagates_timeout(self):
        server = Mock()
        server.poll.return_value = None
        server.wait.side_effect = [api.subprocess.TimeoutExpired("server", 10), -9]
        with self.assertRaises(api.subprocess.TimeoutExpired):
            api.stop_server(server, "log")
        server.terminate.assert_called_once()
        server.kill.assert_called_once()
        self.assertEqual(server.wait.call_count, 2)

    def test_trial_assembles_both_clients(self):
        def pair(write, read, ms):
            return {write: [ms * 1_000_000] * api.COUNT, read: [(ms + 1) * 1_000_000] * api.COUNT}

        redis = pair("SET", "GET", 1), pair("SET", "GET", 3)
        dynamo = pair("PutItem", "GetItem", 5), pair("PutItem", "GetItem", 7)
        with TemporaryDirectory() as tmp, patch.object(api.subprocess, "Popen") as server, \
                patch.object(api.http.client, "HTTPConnection") as conn, \
                patch.object(api, "redis_client", return_value=redis) as redis_call, \
                patch.object(api, "dynamo_client", return_value=dynamo) as dynamo_call:
            server.return_value.poll.return_value = None
            server.return_value.wait.return_value = 0
            conn.return_value.getresponse.return_value.status = 200
            roots = []

            def start(args, *, cwd, **kwargs):
                root = Path(cwd).resolve()
                self.assertNotEqual(root, Path.cwd())
                self.assertEqual(list(root.iterdir()), [])
                self.assertIn("--raftDataDir=data", args)
                self.assertIn("--raftBootstrap", args)
                self.assertIn("--healthAddress=127.0.0.1:18081", args)
                self.assertIn("--redisAddress=127.0.0.1:16379", args)
                self.assertIn("--dynamoAddress=127.0.0.1:18000", args)
                roots.append(root)
                return server.return_value

            server.side_effect = start
            result = api.trial(Path("server"), Path(tmp) / "server.log")
            conn.assert_called_once_with(api.HOST, 18081, timeout=1)
            conn.return_value.request.assert_called_once_with("GET", "/readyz")
            server.return_value.terminate.assert_called_once()
            server.return_value.wait.assert_called_once_with(timeout=10)
            barrier = redis_call.call_args.args[0]
            self.assertIs(barrier, dynamo_call.call_args.args[0])
            self.assertEqual(barrier.parties, 2)
            self.assertEqual(server.call_args.args[0][0], str(Path("server").resolve()))
            server.return_value.reset_mock()
            redis_call.side_effect = ValueError("read failed")
            with self.assertRaisesRegex(ValueError, "read failed"):
                api.trial(Path("server"), Path(tmp) / "failed.log")
            server.return_value.terminate.assert_called_once()
            server.return_value.wait.assert_called_once_with(timeout=10)
            self.assertEqual(len(set(roots)), 2)
            self.assertFalse(any(root.exists() for root in roots))
        self.assertEqual(result, {"fresh": redis[0] | dynamo[0], "populated": redis[1] | dynamo[1]})
        base = {**result, "populated": result["populated"] | {"GetItem": [2_000_000] * api.COUNT}}
        failed, report = api.compare_phases({"baseline": [base] * 5, "candidate": [result] * 5})
        self.assertTrue(failed)
        fresh, populated = report.split("### populated")
        self.assertNotIn("REGRESSION", fresh)
        self.assertIn("GetItem | p99 | 2.000 | 8.000 | 5/5 | REGRESSION", populated)

    def test_refuse_mixed_results(self):
        with TemporaryDirectory() as tmp, chdir(tmp):
            Path("results").mkdir()
            Path("results/summary.md").write_text("previous run")
            with self.assertRaises(FileExistsError):
                api.main()
            self.assertEqual(Path("results/summary.md").read_text(), "previous run")
            self.assertFalse(Path("results/versions.json").exists())

    def test_main_exit_and_summary(self):
        for regression in (None, "fresh", "populated"):
            order = []

            # Four slow pairs in order, fewer if either side is sorted or reversed.
            times = {"baseline": [1, 1, 10, 1, 10], "candidate": [4, 4, 15, 4, 1]}

            def trial(binary, log):
                i = order.count(binary.stem)
                self.assertEqual(log, Path(f"results/{binary.stem}-{i}.log").resolve())
                self.assertEqual(binary.name, binary.stem + ".server")
                order.append(binary.stem)
                raw = dict(zip(("fresh", "populated"), samples()))
                if regression:
                    raw[regression]["GetItem"] = [times[binary.stem][i] * 1_000_000] * api.COUNT
                return raw

            with self.subTest(regression=regression), TemporaryDirectory() as tmp, chdir(tmp), \
                    patch.dict(api.os.environ, clear=True), patch("builtins.print"), \
                    patch.object(api.subprocess, "check_output", side_effect=lambda args, **kw: kw.get("cwd", "go") + "-version\n") as version, \
                    patch.object(api.subprocess, "run") as build, patch.object(api, "trial", trial):
                if regression:
                    with self.assertRaises(SystemExit) as exit:
                        api.main()
                    self.assertEqual(exit.exception.code, "API latency regression")
                else:
                    api.main()
                self.assertEqual(version.call_args_list, [
                    invocation(["go", "version"], text=True),
                    invocation(["git", "rev-parse", "HEAD"], cwd="baseline", text=True),
                    invocation(["git", "rev-parse", "HEAD"], cwd="candidate", text=True),
                ])
                self.assertEqual(len(build.call_args_list), 2)
                for call, side in zip(build.call_args_list, ("baseline", "candidate")):
                    args = call.args[0]
                    self.assertEqual(args, ["go", "build", "-o", str(Path(side + ".server").resolve()), "."])
                    self.assertTrue(call.kwargs["check"])
                    self.assertEqual(call.kwargs["cwd"], side)
                    self.assertEqual(Path(args[args.index("-o") + 1]).name, side + ".server")
                self.assertEqual(order, ["baseline", "candidate", "candidate", "baseline"] * 2
                                 + ["baseline", "candidate"])
                for side in ("baseline", "candidate"):
                    for i in range(5):
                        raw = json.loads(Path(f"results/{side}-{i}.ns.json").read_text())
                        self.assertEqual(set(raw), {"fresh", "populated"})
                        for phase, ops in raw.items():
                            self.assertEqual(set(ops), {"SET", "GET", "GetItem", "PutItem"})
                            for op, values in ops.items():
                                vary = phase == regression and op == "GetItem"
                                ms = times[side][i] if vary else 2
                                self.assertEqual(values, [ms * 1_000_000] * 500)
                versions = json.loads(Path("results/versions.json").read_text())
                self.assertEqual(versions["go"], "go-version")
                self.assertEqual(versions["baseline"], "baseline-version")
                self.assertEqual(versions["candidate"], "candidate-version")
                summary = Path("results/summary.md").read_text()
                self.assertIn("Base baseline-version vs candidate candidate-version", summary)
                fresh, populated = summary.split("### fresh")[1].split("### populated")
                for phase, table in (("fresh", fresh), ("populated", populated)):
                    self.assertEqual(table.count("REGRESSION"), 2 if phase == regression else 0)
                    if phase == regression:
                        for p in (50, 95):
                            self.assertIn(f"GetItem | p{p} | 1.000 | 4.000 | 4/5 | REGRESSION", table)

    def test_last_seed(self):
        data = {}
        with self.assertRaises(ValueError):
            api.seed_history(data.__setitem__, lambda k: "bad" if k == "history:511" else data[k])

    def test_strict_thresholds(self):
        def runs(ns):
            return [dict.fromkeys(api.OPS, [x] * api.COUNT) for x in ns]
        for x, y in [(1_000_004, 2_000_004), (10_000_000, 13_500_000)]:
            self.assertFalse(api.compare(runs([x]*5), runs([y]*5))[0])
            self.assertTrue(api.compare(runs([x]*5), runs([y+1]*5))[0])
        self.assertFalse(api.compare(runs([1_000_000]*2 + [10_000_000]*3),
                                     runs([4_000_000]*2 + [15_000_000]*2 + [1_000_000]))[0])

    def test_unsorted_tail_and_floor(self):
        for delta in (3_000_000, 3_000_001):
            runs = samples()
            for row in runs:
                row["GET"][:6] = [2_000_000 + delta]*6
            self.assertEqual(api.compare(samples(), runs)[0], delta > 3_000_000)

    def test_percentile_matrix(self):
        base, candidate = samples(), samples()
        ops = ("GET", "SET", "GetItem", "PutItem")
        for i, op in enumerate(ops):
            for runs, offset in ((base, 0), (candidate, 1)):
                ms = 10 * (i + 1) + offset
                values = [ms] * 250 + [ms + 2] * 225 + [ms + 4] * 25
                for run in runs:
                    run[op] = [v * 1_000_000 for v in values]
        failed, report = api.compare(base, candidate)
        self.assertFalse(failed)
        for i, op in enumerate(ops):
            for j, p in enumerate((50, 95, 99)):
                ms = 10 * (i + 1) + 2 * j
                self.assertIn(f"| {op} | p{p} | {ms}.000 | {ms+1}.000 | 0/5 | ok |", report)

    def test_intermediate_read(self):
        data = {}
        for phase in ("F", "P"):
            for iteration in (-57, 7, 498):
                with self.subTest(phase=phase, iteration=iteration):
                    def read(k):
                        return "bad" if data[k] == phase + str(iteration) + "x" * 255 else data[k]

                    with self.assertRaisesRegex(ValueError, "Incorrect readback"):
                        api.exercise(data.__setitem__, read, Barrier(1), phase)

    def test_first_seed(self):
        data = {}
        with self.assertRaises(ValueError):
            api.seed_history(data.__setitem__, lambda k: "bad" if k == "history:0" else data[k])

    def test_dynamo_wrong_id(self):
        with patch.object(api.http.client, "HTTPConnection") as connect:
            conn = connect.return_value
            response = conn.getresponse.return_value
            response.status = 200
            wrong = {"Item": {"id": {"S": "wrong"}, "value": {"S": "F-64" + "x"*255}}}
            response.read.side_effect = [b"{}", b"{}", json.dumps(wrong).encode()]
            with self.assertRaisesRegex(ValueError, "primary key"):
                api.dynamo_client(None)
            connect.assert_called_once_with(api.HOST, 18000, timeout=10)
            create, write, read = conn.request.call_args_list
            for call, op in zip((create, write, read), ("CreateTable", "PutItem", "GetItem")):
                method, path, body, headers = call.args
                self.assertEqual((method, path), ("POST", "/"))
                self.assertEqual(headers, {
                    "Content-Type": "application/x-amz-json-1.0",
                    "X-Amz-Target": "DynamoDB_20120810." + op,
                })
                self.assertEqual(json.loads(body)["TableName"], "latency")
            query = json.loads(read.args[2])
            self.assertIs(query["ConsistentRead"], True)
            self.assertEqual(query["Key"]["id"], json.loads(write.args[2])["Item"]["id"])
            conn.close.assert_called_once()

    def test_dynamo_rejects_error_response(self):
        conn = Mock()
        conn.getresponse.return_value.status = 503
        conn.getresponse.return_value.read.return_value = b"{}"
        with self.assertRaises(RuntimeError):
            api.dynamo(conn, "GetItem")

    def test_percentile_ranks(self):
        for p, boundary in ((50, 250), (95, 25), (99, 5)):
            for slow, ms in ((boundary, 2), (boundary + 1, 7)):
                with self.subTest(p=p, slow=slow):
                    runs = samples()
                    for row in runs:
                        row["GET"][:slow] = [7_000_000] * slow
                    _, report = api.compare(samples(), runs)
                    self.assertIn(f"GET | p{p} | 2.000 | {ms}.000 |", report)

    def test_client_phase_order(self):
        for client, write, read, middle in (
            (api.redis_client, "SET", "GET", ["wait", "seed", "wait"]),
            (api.dynamo_client, "PutItem", "GetItem", ["wait", "wait"]),
        ):
            steps = []
            start = Mock()
            start.wait.side_effect = lambda timeout: steps.append("wait")

            def measure(write_key, read_key, barrier, prefix):
                self.assertIs(barrier, start)
                steps.append(prefix)
                return {"write": [1], "read": [2]} if prefix == "F" else {"write": [3], "read": [4]}

            with self.subTest(client=client.__name__), patch.object(api.socket, "create_connection"), \
                    patch.object(api, "dynamo"), patch.object(api, "exercise", side_effect=measure) as exercise, \
                    patch.object(api, "seed_history") as seed:
                seed.side_effect = lambda *args: steps.append("seed")
                fresh, populated = client(start)
                self.assertEqual(fresh, {write: [1], read: [2]})
                self.assertEqual(populated, {write: [3], read: [4]})
                self.assertEqual(steps, ["F", *middle, "P"])
                if client is api.redis_client:
                    self.assertEqual(seed.call_args.args, exercise.call_args.args[:2])

    def test_p95_noise(self):
        for delta in (1_000_000, 1_000_001):
            runs = samples()
            for run in runs:
                run["GET"][-26:] = [2_000_000 + delta] * 26
            self.assertEqual(api.compare(samples(), runs)[0], delta > 1_000_000)

    def test_server_exit(self):
        server = Mock()
        server.poll.return_value = 0
        with self.assertRaisesRegex(RuntimeError, "before shutdown"):
            api.stop_server(server, "server.log")
        server.terminate.assert_not_called()
        server.poll.return_value = None
        for code in (0, -api.signal.SIGTERM):
            server.wait.return_value = code
            api.stop_server(server, "server.log")
        server.wait.return_value = 2
        with self.assertRaisesRegex(RuntimeError, "during shutdown"):
            api.stop_server(server, "server.log")
        server.wait.side_effect = [api.subprocess.TimeoutExpired("server", 10), -9]
        with self.assertRaises(api.subprocess.TimeoutExpired):
            api.stop_server(server, "server.log")
        server.kill.assert_called_once_with()
