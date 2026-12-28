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
