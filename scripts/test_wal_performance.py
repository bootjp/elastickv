import json
from contextlib import chdir
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import call as invocation, patch

import wal_performance as wal


WORKLOADS = {
    "BenchmarkAsyncWALPublishVerifiedRead",
    "BenchmarkMVCCWALResumePair/full",
    "BenchmarkMVCCWALResumePair/resume",
    "BenchmarkMVCCWALUncommitted42MiB",
    "BenchmarkMVCCWALMultiSegmentResume/full",
    "BenchmarkMVCCWALMultiSegmentResume/resume",
}


def benchmark_output(ns=100, size=0, allocations=0):
    return "\n".join(
        f"{name}-2 100 {ns} ns/op {size} B/op {allocations} allocs/op"
        + (" 10 ms/readback" if name.startswith("BenchmarkMVCCWALMultiSegmentResume/") else "")
        for name in sorted(WORKLOADS)
    )


def sample(ns=100, size=0, allocations=0):
    return wal.parse(benchmark_output(ns, size, allocations))


class RegressionTest(unittest.TestCase):
    def test_median_budget_with_four_slow_pairs(self):
        for field, floor, relative in (("ns", 10, 1350), ("size", 64, 1250), ("allocations", 2, 1250)):
            for baseline, limit in ((3, 3 + floor), (1000, relative)):
                for delta in (-1, 0, 1):
                    with self.subTest(metric=field, baseline=baseline, delta=delta):
                        base = [sample(**{field: x}) for x in (1, 1, baseline, baseline, baseline)]
                        # Four pairs qualify even when the median only reaches the threshold.
                        small = 2 + floor
                        values = (small, small, limit + delta, 2000, 2000)
                        candidate = [sample(**{field: x}) for x in values]
                        self.assertEqual(wal.compare(base, candidate)[0], delta > 0)

    def test_fourth_pair_budget_with_slow_median(self):
        # Median rises from 100 to 500. Exactly three other pairs qualify.
        for field, floor, relative in (("ns", 10, 1350), ("size", 64, 1250), ("allocations", 2, 1250)):
            for baseline, limit in ((3, 3 + floor), (1000, relative)):
                for delta in (-1, 0, 1):
                    with self.subTest(metric=field, baseline=baseline, delta=delta):
                        base = [sample(**{field: x}) for x in (baseline, 100, 100, 100, 100)]
                        values = (limit + delta, 500, 500, 500, 100)
                        candidate = [sample(**{field: x}) for x in values]
                        self.assertEqual(wal.compare(base, candidate)[0], delta > 0)

    def test_preserve_pairing(self):
        base = [sample(ns) for ns in (100, 100, 100, 1000, 1000)]
        candidate = [400, 400, 400, 1500, 100]
        self.assertTrue(wal.compare(base, [sample(ns) for ns in candidate])[0])
        self.assertFalse(wal.compare(base, [sample(ns) for ns in sorted(candidate)])[0])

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
            with self.assertRaises(ValueError):
                wal.parse(invalid)
        with self.assertRaises(ValueError):
            sample(float("nan"))
        with self.assertRaises(ValueError):
            wal.compare([sample()], [sample()])


    def test_workload_isolation(self):
        for name in WORKLOADS:
            for unit in ("ns/op", "B/op", "allocs/op"):
                with self.subTest(name=name, unit=unit):
                    base = sample()
                    for i, workload in enumerate(sorted(WORKLOADS)):
                        for j, metric in enumerate(("ns/op", "B/op", "allocs/op")):
                            base[workload][metric] = 10 * i + j + 1
                    row = {key: metrics.copy() for key, metrics in base.items()}
                    before = base[name][unit]
                    row[name][unit] = 200
                    failed, report = wal.compare([base] * 5, [row] * 5)
                    self.assertTrue(failed)
                    self.assertEqual(report.count("REGRESSION"), 1)
                    self.assertIn(f"| {name} | {unit} | {before} | 200 | REGRESSION", report)

    def test_required_workloads(self):
        self.assertEqual(wal.EXPECTED, WORKLOADS)
        rows = benchmark_output().splitlines()
        for i, name in enumerate(sorted(WORKLOADS)):
            with self.subTest(missing=name), self.assertRaises(ValueError):
                wal.parse("\n".join(rows[:i] + rows[i+1:]))

    def test_parse_preserves_workload_and_unit(self):
        rows = ["goos: linux", "goarch: amd64"]
        expected = {}
        for i, name in enumerate(sorted(WORKLOADS, reverse=True), start=1):
            rows.append(f"{name}-16\t1000\t{i*30} B/op\t{i*10}.5 ns/op\t{i} allocs/op")
            expected[name] = {"ns/op": i * 10 + 0.5, "B/op": i * 30, "allocs/op": i}
            if name.startswith("BenchmarkMVCCWALMultiSegmentResume/"):
                rows[-1] += "\t10 ms/readback"
                expected[name]["ms/readback"] = 10
        self.assertEqual(wal.parse("\n".join(rows + ["PASS"])), expected)

    def test_invalid_benchmark_row(self):
        raw = benchmark_output()
        for bad in ("0 100", "-1 100", "100 0", "100 -1", "100 inf", "100 invalid"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                wal.parse(raw.replace("100 100 ns/op", bad + " ns/op", 1))
        for extra in (" 123", " invalid extra", " -1 B/op"):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                wal.parse(raw + extra)

    def test_complete_unique_metrics(self):
        raw = benchmark_output()
        self.assertEqual(wal.parse(raw).keys(), WORKLOADS)
        for metric in ("100 ns/op", "0 B/op", "0 allocs/op", "10 ms/readback"):
            with self.subTest(missing=metric), self.assertRaises(ValueError):
                wal.parse(raw.replace(metric, "", 1))
        with self.assertRaises(ValueError):
            wal.parse(raw.replace("100 ns/op", "99 ns/op 100 ns/op", 1))

    # Four slow pairs in order, fewer if either side is sorted or reversed.
    times = {"baseline": [100, 100, 1000, 100, 1000], "candidate": [400, 400, 1500, 400, 100]}

    def run_main(self, blocked_output, regression=False):
        order = []
        builds = []

        def run(args, *, stdout=None, **kwargs):
            self.assertTrue(kwargs["check"])
            self.assertEqual(kwargs["env"]["GOMAXPROCS"], "2")
            if args[0] == "go":
                self.assertEqual(args[:4], ["go", "test", "-c", "-o"])
                self.assertEqual(args[-1], "./internal/raftengine/etcd")
                builds.append((kwargs["cwd"], Path(args[args.index("-o") + 1]).name))
                return
            self.assertEqual(Path(kwargs["cwd"]), Path(args[0]).stem / Path("internal/raftengine/etcd"))
            self.assertEqual(kwargs["stderr"], wal.subprocess.STDOUT)
            if "-test.run=^TestAsyncWALReadDuringBlockedSave$" in args:
                self.assertEqual(Path(args[0]).name, "candidate.test")
                stdout.write(blocked_output)
            else:
                self.assertIn("-test.run=^$", args)
                self.assertIn("-test.benchtime=1s", args)
                self.assertIn("-test.benchmem", args)
                selector, = [arg.removeprefix("-test.bench=") for arg in args if arg.startswith("-test.bench=")]
                for workload in WORKLOADS:
                    self.assertRegex(workload.split("/")[0], selector)
                side = Path(args[0]).stem
                i = order.count(side)
                order.append(side)
                stdout.write(benchmark_output(self.times[side][i] if regression else 100))

        with patch.dict(wal.os.environ, clear=True), patch("builtins.print"), \
                patch.object(wal.subprocess, "check_output", side_effect=lambda args, **kw: kw.get("cwd", "go") + "-version\n") as version, \
                patch.object(wal.subprocess, "run", run):
            try:
                wal.main()
            finally:
                self.assertEqual(version.call_args_list, [
                    invocation(["go", "version"], text=True),
                    invocation(["git", "rev-parse", "HEAD"], cwd="baseline", text=True),
                    invocation(["git", "rev-parse", "HEAD"], cwd="candidate", text=True),
                ])
                self.assertEqual(builds, [("baseline", "baseline.test"), ("candidate", "candidate.test")])
                if Path("results/summary.md").exists():
                    self.assertEqual(order, ["baseline", "candidate", "candidate", "baseline"] * 2
                                     + ["baseline", "candidate"])

    def test_blocked_save_must_run(self):
        for output in ("testing: warning: no tests to run\nPASS\n",
                       "--- SKIP: TestAsyncWALReadDuringBlockedSave (0.00s)\nPASS\n",
                       "--- PASS: TestAsyncWALReadDuringBlockedSaveOther (0.00s)\nPASS\n"):
            with self.subTest(output=output), TemporaryDirectory() as tmp, chdir(tmp), \
                    self.assertRaisesRegex(ValueError, "Missing blocked-save read test"):
                self.run_main(output)

    def test_refuse_mixed_results(self):
        with TemporaryDirectory() as tmp, chdir(tmp):
            Path("results").mkdir()
            Path("results/summary.md").write_text("previous run")
            with self.assertRaises(FileExistsError):
                wal.main()
            self.assertEqual(Path("results/summary.md").read_text(), "previous run")
            self.assertFalse(Path("results/versions.json").exists())

    def test_main_exit_and_summary(self):
        passed = "--- PASS: TestAsyncWALReadDuringBlockedSave (0.01s)\nPASS\n"
        for regression in (False, True):
            with self.subTest(regression=regression), TemporaryDirectory() as tmp, chdir(tmp):
                if regression:
                    with self.assertRaises(SystemExit) as exit:
                        self.run_main(passed, regression=True)
                    self.assertEqual(exit.exception.code, "WAL performance regression")
                else:
                    self.run_main(passed)
                for side in ("baseline", "candidate"):
                    for i in range(5):
                        raw = Path(f"results/{side}-{i}.txt").read_text()
                        self.assertEqual(raw, benchmark_output(self.times[side][i] if regression else 100))
                versions = json.loads(Path("results/versions.json").read_text())
                self.assertEqual(versions["go"], "go-version")
                self.assertEqual(versions["baseline"], "baseline-version")
                self.assertEqual(versions["candidate"], "candidate-version")
                summary = Path("results/summary.md").read_text()
                self.assertIn("Base baseline-version vs candidate candidate-version", summary)
                self.assertIn("BenchmarkAsyncWALPublishVerifiedRead", summary)
                self.assertEqual("REGRESSION" in summary, regression)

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
        rows = benchmark_output().splitlines()
        with self.assertRaises(ValueError):
            wal.parse("\n".join(rows + rows[:1]))


    def test_exact_noise_boundaries(self):
        for count in (2, 3):
            self.assertEqual(wal.compare([sample()]*5, [sample(allocations=count)]*5)[0], count > 2)
        for size in (64, 65):
            self.assertEqual(wal.compare([sample()]*5, [sample(size=size)]*5)[0], size > 64)
        for ns in ("20.01", "20.02"):
            self.assertEqual(wal.compare([sample("10.01")]*5, [sample(ns)]*5)[0], ns == "20.02")


if __name__ == "__main__":
    unittest.main()
