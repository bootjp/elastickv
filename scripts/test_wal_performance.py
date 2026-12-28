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


if __name__ == "__main__":
    unittest.main()
