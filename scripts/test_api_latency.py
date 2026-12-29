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
