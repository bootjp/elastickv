import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from argparse import Namespace
from unittest.mock import Mock, patch

import api_latency_gate as gate
import grpc_latency_ci as ci


def pr(number, sha, branch="main"):
    return {"number": number, "merge_commit_sha": sha,
            "merged_at": "2027-01-01T00:00:00Z", "base": {"ref": branch}}


class DiagnosisTest(unittest.TestCase):
    def test_groups_rebase_commits_and_keeps_unattributed_boundaries(self):
        commits = ["squash", "rebase-start", "rebase-end", "direct", "merge"]
        associations = {"squash": [pr(17, "squash")],
                        "rebase-start": [pr(18, "rebase-end")],
                        "rebase-end": [pr(18, "rebase-end")],
                        "direct": [pr(19, "direct", "other")],
                        "merge": [pr(20, "merge"), pr(21, "other")]}
        self.assertEqual(ci.pr_boundaries(commits, associations),
                         [("squash", 17), ("rebase-end", 18), ("direct", None), ("merge", 20)])

    def test_discontinuous_or_ambiguous_associations_do_not_hide_commits(self):
        commits = ["early", "direct", "end"]
        associations = {"early": [pr(1, "end")], "direct": [],
                        "end": [pr(1, "end"), pr(2, "end")]}
        self.assertEqual(ci.pr_boundaries(commits, associations),
                         [("early", None), ("direct", None), ("end", None)])

    def test_search_finds_first_bad_pr_with_logarithmic_comparisons(self):
        steps = [(str(i), i + 1) for i in range(8)]
        for first_bad in range(len(steps)):
            tested = []

            def regressed(sha):
                tested.append(sha)
                return int(sha) >= first_bad

            with self.subTest(first_bad=first_bad):
                prior = str(first_bad - 1) if first_bad else "base"
                self.assertEqual(ci.boundary_search("base", steps, regressed),
                                 (prior, str(first_bad), first_bad + 1))
                self.assertLessEqual(len(tested), 4)

    def test_window_excludes_side_branch_commits(self):
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            def git(*args):
                return ci.git(repo, *args)

            subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True)
            git("config", "user.name", "Fixture")
            git("config", "user.email", "fixture@example.com")
            git("config", "commit.gpgsign", "false")
            git("commit", "--allow-empty", "-qm", "base")
            base = git("rev-parse", "HEAD")
            git("switch", "-qc", "side")
            git("commit", "--allow-empty", "-qm", "PR work")
            interior = git("rev-parse", "HEAD")
            git("switch", "-q", "main")
            git("merge", "--no-ff", "-qm", "merge", "side")
            head = git("rev-parse", "HEAD")
            self.assertEqual(ci.first_parent_window(repo, head, base, head), [head])
            with self.assertRaises(ValueError):
                ci.first_parent_window(repo, head, interior, head)

    def test_diagnosis_rechecks_adjacent_pr_with_the_original_signal(self):
        first, culprit, tip = ("1" * 40, "2" * 40, "3" * 40)
        base = "0" * 40
        signal = {"phase": "healthy", "role": "leader", "operation": "Scan", "metric": "wire p99",
                  "baseline_ms": 2, "candidate_ms": 50, "breached_pairs": 3, "regression": True}
        other = signal | {"operation": "Get", "candidate_ms": 30, "breached_pairs": 2}
        for adjacent in ([signal], [other]):
            with self.subTest(adjacent=adjacent), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                args = Namespace(history=root, main_sha=tip, base_sha=base, candidate_sha=tip,
                                 repository="bootjp/elastickv", evidence=root, scratch=root)
                runner = Mock(binaries=root)
                comparisons = {(base, tip): [signal, other], (base, culprit): [signal],
                               (base, first): [other], (first, culprit): adjacent}
                runner.compare.side_effect = lambda before, after: comparisons[(before, after)]
                for sha in (first, culprit, tip, base):
                    (root / f"{sha}.server").touch()
                with (patch.object(ci, "verify_checkout"),
                      patch.object(ci, "first_parent_window", return_value=[first, culprit, tip]),
                      patch.object(ci.subprocess, "run"),
                      patch.object(ci, "command_output", side_effect=[
                          json.dumps([[pr(i, sha)]]) for i, sha in enumerate((first, culprit, tip), start=10)
                      ]),
                      patch.object(ci, "publish")):
                    self.assertEqual(ci.diagnose(args, runner), 1)
                report = json.loads((root / "diagnosis.json").read_bytes())
                self.assertEqual((report["last_good"], report["first_bad"], report["boundary_pull_request"]),
                                 (first, culprit, 11))
                self.assertEqual(report["adjacent_regression"], adjacent == [signal])
                self.assertEqual(report["confirmed_pull_request"], 11 if adjacent == [signal] else None)
                runner.compare.assert_called_with(first, culprit)


class ResultTest(unittest.TestCase):
    def test_proven_noncommits_have_separate_paired_threshold(self):
        count = 300
        completed = {"wire_ns": 2_000_000, "scheduled_ns": 2_000_000, "error": None, "outcome": "ok"}
        rejected = completed | {"wire_ns": 100_000, "outcome": ci.grpc_gate.NONCOMMIT}

        def trials(rejections):
            runs = []
            for rejected_count in rejections:
                run = {phase: {role: {op: [completed] * count for op in ci.grpc_gate.OPS}
                               for role in gate.ROLES} for phase in gate.PHASES}
                run["healthy"]["follower"]["Put"][:rejected_count] = [rejected] * rejected_count
                runs.append(run)
            return runs

        for rejections, failed in (([1, 1, 0], False), ([2, 2, 0], True), ([2, 1, 0], False)):
            evidence = {"baseline": trials([0, 0, 0]), "candidate": trials(rejections)}
            rows = ci.grpc_gate.comparison_rows(evidence, count)
            bad = [row for row in rows if row["regression"]]
            self.assertEqual(len(bad), int(failed))
            if failed:
                self.assertEqual(ci.grpc_gate.signal(bad[0]),
                                 ("healthy", "follower", "Put", ci.grpc_gate.NONCOMMIT_METRIC))
        with self.assertRaisesRegex(ValueError, "baseline noncommit"):
            ci.grpc_gate.comparison_rows({"baseline": trials([4, 0, 0]), "candidate": trials([0, 0, 0])}, count)

    def test_run_identity_digest_and_result_must_match(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {
            "GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "2", "GITHUB_WORKFLOW_SHA": "c" * 40,
        }):
            result = Path(directory)
            base, candidate = "a" * 40, "b" * 40
            run = {"baseline_sha": base, "candidate_sha": candidate,
                   "run_id": "42", "run_attempt": "2", "workflow_sha": "c" * 40}
            self.write_result(result, run)
            self.assertEqual(len(ci.verify_result(result, base, candidate, 0, {})), 100)
            with self.assertRaisesRegex(ValueError, "identity"):
                ci.verify_result(result, base, "d" * 40, 0, {})
            with self.assertRaisesRegex(ValueError, "exit"):
                ci.verify_result(result, base, candidate, 1, {})
            (result / "rows.json").write_text("[]")
            with self.assertRaisesRegex(ValueError, "digest"):
                ci.verify_result(result, base, candidate, 0, {})
            self.write_result(result, run | {"run_attempt": "1"})
            with self.assertRaisesRegex(ValueError, "identity"):
                ci.verify_result(result, base, candidate, 0, {})

    @staticmethod
    def write_result(root, metadata):
        run, rows = root / "run.json", root / "rows.json"
        run.write_text(json.dumps(metadata))
        rows.write_text(json.dumps([
            {"phase": phase, "role": role, "operation": op, "metric": metric,
             "breached_pairs": 0, "regression": False}
            | ({"baseline_ms": 1, "candidate_ms": 1}
               if metric != ci.grpc_gate.NONCOMMIT_METRIC
               else {"baseline_percent": 0, "candidate_percent": 0})
            for phase, role, op, metric in sorted(ci.expected_signals())
        ]))
        (root / "verdict.json").write_text(json.dumps({
            "result": "PASS", "metadata_sha256": gate.digest(run), "rows_sha256": gate.digest(rows),
        }))


if __name__ == "__main__":
    unittest.main()
