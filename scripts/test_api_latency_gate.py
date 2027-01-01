import unittest

import api_latency_gate as gate


def run(value=2_000_000):
    return {
        phase: {
            role: {
                op: [{"wire_ns": value, "scheduled_ns": value, "error": None}
                     for _ in range(100)]
                for op in gate.OPS
            }
            for role in gate.ROLES
        }
        for phase in gate.PHASES
    }


class LatencyGateTest(unittest.TestCase):
    def test_two_paired_tail_regressions_fail(self):
        base = [run() for _ in range(gate.ROUNDS)]
        candidate = [run() for _ in range(gate.ROUNDS)]
        slow = candidate[0]["one_follower_down"]["follower"]["PutItem"]
        slow[-2]["scheduled_ns"] = 25_000_000
        slow[-1]["scheduled_ns"] = 25_000_000
        evidence = {"baseline": base, "candidate": candidate}
        self.assertFalse(gate.compare(evidence, 100, gate.PHASES)[0])
        candidate[-1] = candidate[0]
        failed, report = gate.compare(evidence, 100, gate.PHASES)
        self.assertTrue(failed)
        self.assertIn("follower | PutItem | scheduled p99 | 2.000 | 25.000 | 2/3 | REGRESSION", report)
        self.assertEqual(report.count("REGRESSION"), 1)

    def test_requires_both_absolute_and_relative_thresholds(self):
        for base, candidate in ((2, 12), (80, 100), (80, 120)):
            with self.subTest(base=base, candidate=candidate):
                evidence = {"baseline": [run(base * 1_000_000)] * gate.ROUNDS,
                            "candidate": [run(candidate * 1_000_000)] * gate.ROUNDS}
                self.assertFalse(gate.compare(evidence, 100, gate.PHASES)[0])

    def test_missing_or_invalid_requests_never_pass(self):
        for side in ("baseline", "candidate"):
            for problem in ("round", "phase", "role", "api", "sample", "error", "zero"):
                with self.subTest(side=side, problem=problem):
                    evidence = {s: [run() for _ in range(gate.ROUNDS)] for s in ("baseline", "candidate")}
                    runs = evidence[side]
                    roles = runs[0]["healthy"]
                    ops = roles["leader"]
                    stream = ops["SMEMBERS"]
                    if problem == "round":
                        runs.pop()
                    elif problem == "phase":
                        runs[0].pop("healthy")
                    elif problem == "role":
                        roles.pop("leader")
                    elif problem == "api":
                        ops.pop("SMEMBERS")
                    elif problem == "sample":
                        stream.pop()
                    elif problem == "error":
                        stream[0]["error"] = "TimeoutError"
                    else:
                        stream[0]["wire_ns"] = 0
                    with self.assertRaisesRegex(ValueError, side):
                        gate.compare(evidence, 100, gate.PHASES)


if __name__ == "__main__":
    unittest.main()
