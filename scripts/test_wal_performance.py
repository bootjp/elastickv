import unittest

import wal_performance as wal


def sample(ns=100, size=0, allocations=0):
    return wal.parse("\n".join(
        f"{name}-2 100 {ns} ns/op {size} B/op {allocations} allocs/op"
        for name in wal.EXPECTED
    ))


class RegressionTest(unittest.TestCase):
    def test_noise_and_outliers(self):
        base = [sample()] * 5
        for measurements in ([sample(120)] * 5, [sample(200)] * 3 + base[:2]):
            self.assertFalse(wal.compare(base, measurements)[0])

    def test_repeated_regression(self):
        base = [sample()] * 5
        for row in (sample(150), sample(size=1024), sample(allocations=10)):
            self.assertTrue(wal.compare(base, [row] * 4 + base[:1])[0])

    def test_missing_and_invalid_results(self):
        for invalid in ("PASS", "BenchmarkMVCCWALResumePair/full-2 1 2 ns/op"):
            with self.assertRaises((ValueError, KeyError)):
                wal.parse(invalid)
        with self.assertRaises(ValueError):
            sample(float("nan"))
        with self.assertRaises(ValueError):
            wal.compare([sample()], [sample()])


    def test_workload_isolation(self):
        for name in wal.EXPECTED:
            row = sample()
            row[name]["ns/op"] = 200
            failed, report = wal.compare([sample()]*5, [row]*5)
            self.assertTrue(failed)
            self.assertEqual(report.count("REGRESSION"), 1)
            self.assertIn(f"| {name} | ns/op | 100 | 200 | REGRESSION", report)

    def test_complete_unique_metrics(self):
        rows = [f"{name}-2 100 100 ns/op 0 B/op 0 allocs/op" for name in wal.EXPECTED]
        with self.assertRaises(ValueError):
            wal.parse("\n".join(rows[:-1]))
        with self.assertRaises(ValueError):
            wal.parse("\n".join(rows).replace("100 ns/op", "99 ns/op 100 ns/op", 1))

    def test_absolute_floor_and_median(self):
        self.assertFalse(wal.compare([sample()]*5, [sample(allocations=2)]*5)[0])
        self.assertFalse(wal.compare([sample()]*2 + [sample(1000)]*3,
                                     [sample(200)]*2 + [sample(1500)]*2 + [sample()])[0])


    def test_wal_threshold_edges(self):
        for field in ("size", "allocations"):
            base = [sample(**{field: 1000})]*5
            for value in (1250, 1251):
                self.assertEqual(wal.compare(base, [sample(**{field: value})]*5)[0], value > 1250)
        for value in (1350, 1351):
            self.assertEqual(wal.compare([sample(1000)]*5, [sample(value)]*5)[0], value > 1350)
        for value in (20, 21):
            self.assertEqual(wal.compare([sample(10)]*5, [sample(value)]*5)[0], value > 20)

    def test_duplicate_workload(self):
        rows = [f"{name}-2 100 100 ns/op 0 B/op 0 allocs/op" for name in wal.EXPECTED]
        with self.assertRaises(ValueError):
            wal.parse("\n".join(rows + rows[:1]))


    def test_exact_noise_boundaries(self):
        for size in (64, 65):
            self.assertEqual(wal.compare([sample()]*5, [sample(size=size)]*5)[0], size > 64)
        for ns in ("20.01", "20.02"):
            self.assertEqual(wal.compare([sample("10.01")]*5, [sample(ns)]*5)[0], ns == "20.02")


if __name__ == "__main__":
    unittest.main()
