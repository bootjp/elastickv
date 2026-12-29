import unittest

import api_latency as api


def samples():
    return [{op: [2_000_000] * api.COUNT for op in api.OPS} for _ in range(api.ROUNDS)]


class TestLatency(unittest.TestCase):
    def test_each_api_tail_latency(self):
        for op in api.OPS:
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
        self.assertEqual(len(data), 512)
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

    def test_final_write(self):
        from threading import Barrier
        data = {}

        def drop_last(key, value):
            if value != str(api.COUNT - 1) + "x" * 256:
                data[key] = value

        with self.assertRaisesRegex(ValueError, "final readback"):
            api.exercise(drop_last, data.get, Barrier(1))
        times = api.exercise(data.__setitem__, data.get, Barrier(1))
        self.assertEqual(len(times["read"]), api.COUNT)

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
        failed, report = api.compare(samples(), samples())
        self.assertFalse(failed)
        for op in api.OPS:
            for p in (50, 95, 99):
                self.assertIn(f"| {op} | p{p} |", report)

    def test_intermediate_read(self):
        from threading import Barrier
        data = {}
        with self.assertRaisesRegex(ValueError, "Incorrect readback"):
            api.exercise(data.__setitem__, lambda k: "bad" if k == "7" else data[k], Barrier(1))

    def test_first_seed(self):
        data = {}
        with self.assertRaises(ValueError):
            api.seed_history(data.__setitem__, lambda k: "bad" if k == "history:0" else data[k])

    def test_dynamo_wrong_id(self):
        from unittest.mock import patch
        def respond(conn, op, **kwargs):
            if op == "GetItem":
                self.assertIs(kwargs["ConsistentRead"], True)
                return {"Item": {"id": {"S": "wrong"}, "value": {"S": "-64" + "x"*256}}}
        with patch.object(api, "dynamo", respond), self.assertRaisesRegex(ValueError, "primary key"):
            api.dynamo_client(None)

    def test_percentile_ranks(self):
        runs = samples()
        for row in runs:
            row["GET"][:26] = [7_000_000] * 26
            row["GET"][:6] = [12_000_000] * 6
        _, report = api.compare(samples(), runs)
        for p, ms in [(50, 2), (95, 7), (99, 12)]:
            self.assertIn(f"GET | p{p} | 2.000 | {ms}.000 |", report)

    def test_redis_phase_order(self):
        from threading import Barrier
        from unittest.mock import patch
        with patch.object(api.socket, "create_connection"), patch.object(api, "exercise") as exercise, \
                patch.object(api, "seed_history") as seed:
            steps = []
            def measure(*args):
                steps.append("measure")
                return {"write": [len(steps)], "read": [len(steps)+1]}
            exercise.side_effect = measure
            seed.side_effect = lambda *args: steps.append("seed")
            fresh, populated = api.redis_client(Barrier(1))
            self.assertEqual(fresh, {"SET": [1], "GET": [2]})
            self.assertEqual(populated, {"SET": [3], "GET": [4]})
            self.assertEqual(steps, ["measure", "seed", "measure"])
            self.assertEqual(seed.call_args.args, exercise.call_args.args[:2])

    def test_p95_noise(self):
        for delta in (1_000_000, 1_000_001):
            runs = samples()
            for run in runs:
                run["GET"][-26:] = [2_000_000 + delta] * 26
            self.assertEqual(api.compare(samples(), runs)[0], delta > 1_000_000)

    def test_server_exit(self):
        from unittest.mock import Mock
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
