"""Build and run the gRPC comparison on one runner, including PR-level diagnosis."""

import argparse
import json
import math
import os
from pathlib import Path
import re
import subprocess
import time

import api_latency_gate as gate
import grpc_latency_gate as grpc_gate

IMAGE = "python:3.14-slim@sha256:6d1ef73b35eb9aa9e2e268517bc82e2e8ec7a74dbac397b46c70b020331084d0"
CONTROL = Path(__file__).resolve().parents[1]
SERVER_UID = 65534


def command_output(*args):
    return subprocess.check_output(args, text=True).strip()


def git(repo, *args):
    return command_output("git", "-C", str(repo), *args)


def validate_sha(sha):
    if not grpc_gate.SHA.fullmatch(sha):
        raise ValueError("Expected a full commit SHA")
    return sha


def verify_checkout(repo, sha):
    if git(repo, "rev-parse", "HEAD") != validate_sha(sha):
        raise ValueError(f"Checkout does not match {sha}")


def expected_signals():
    return {(phase, role, op, f"{metric} p{percentile}")
            for phase in gate.PHASES for role in gate.ROLES for op in grpc_gate.OPS
            for metric in ("wire", "scheduled") for percentile in gate.FLOORS_MS} | {
                (phase, role, "Put", grpc_gate.NONCOMMIT_METRIC)
                for phase in gate.PHASES for role in gate.ROLES
            }


def row_values(row):
    units = "percent" if row["metric"] == grpc_gate.NONCOMMIT_METRIC else "ms"
    return row[f"baseline_{units}"], row[f"candidate_{units}"]


def regression_strength(row):
    a, b = row_values(row)
    return b / a if a else math.inf


def verify_result(result, base, candidate, exit_code, expected):
    run_file = result / "run.json"
    rows_file = result / "rows.json"
    run = json.loads(run_file.read_bytes())
    verdict = json.loads((result / "verdict.json").read_bytes())
    rows = json.loads(rows_file.read_bytes())
    identity = {
        "baseline_sha": base, "candidate_sha": candidate,
        "run_id": os.getenv("GITHUB_RUN_ID"), "run_attempt": os.getenv("GITHUB_RUN_ATTEMPT"),
        "workflow_sha": os.getenv("GITHUB_WORKFLOW_SHA"),
    } | expected
    if any(run.get(k) != v for k, v in identity.items()):
        raise ValueError("Result profile, revisions, binaries or run identity do not match")
    if (verdict["metadata_sha256"] != gate.digest(run_file)
            or verdict["rows_sha256"] != gate.digest(rows_file)
            or grpc_gate.OUTCOMES.get(verdict["result"]) != exit_code):
        raise ValueError("Result digest or process exit does not match the verdict")
    if verdict["result"] == "MEASUREMENT FAILED":
        raise ValueError("Comparison did not produce measurements; see the per-trial artifacts")
    signals = expected_signals()
    if len(rows) != len(signals) or {grpc_gate.signal(row) for row in rows} != signals:
        raise ValueError("Missing, duplicate or unexpected regression rows")
    for row in rows:
        hits = row["breached_pairs"]
        percent = row["metric"] == grpc_gate.NONCOMMIT_METRIC
        if (type(hits) is not int or not 0 <= hits <= gate.ROUNDS
                or row["regression"] is not (hits >= 2)
                or any(type(value) not in (int, float) or not math.isfinite(value)
                       or (not 0 <= value <= 100 if percent else value <= 0)
                       for value in row_values(row))):
            raise ValueError("Invalid regression row")
    if bool(exit_code) != any(row["regression"] for row in rows):
        raise ValueError("Verdict does not match the regression rows")
    return rows


class Runner:
    def __init__(self, evidence, scratch, seconds):
        self.evidence = evidence
        self.scratch = scratch
        self.seconds = seconds
        self.binaries = scratch / "binaries"
        self.binaries.mkdir(parents=True)
        evidence.mkdir()
        self.probe = self.binaries / "probe"
        sha = git(CONTROL, "rev-parse", "HEAD")
        self.build(CONTROL, sha, self.probe, "./cmd/grpc-latency-probe")

    def build(self, repo, sha, binary, package):
        verify_checkout(repo, sha)
        with (self.evidence / f"{binary.name}-build.log").open("wb") as log:
            env = {key: value for key, value in os.environ.items() if key not in ("GH_TOKEN", "GITHUB_TOKEN")}
            env["CGO_ENABLED"] = "0"
            subprocess.run(["go", "build", "-mod=readonly", "-buildvcs=true", "-o", str(binary), package],
                           cwd=repo, stdout=log, stderr=subprocess.STDOUT, env=env, check=True)
        build_info = command_output("go", "version", "-m", str(binary))
        (self.evidence / f"{binary.name}-build-info.txt").write_text(build_info + "\n")
        flags = {line.strip().split("\t")[-1] for line in build_info.splitlines()}
        if not {f"vcs.revision={sha}", "vcs.modified=false"} <= flags:
            raise ValueError(f"{binary.name}: wrong or modified source revision")

    def build_server(self, repo, sha):
        binary = self.binaries / f"{validate_sha(sha)}.server"
        if not binary.exists():
            self.build(repo, sha, binary, ".")
        return binary

    def compare(self, base, candidate, *, confirm=False):
        name = f"{base[:12]}-{candidate[:12]}" + ("-confirmation" if confirm else "")
        base_binary = self.binaries / f"{base}.server"
        candidate_binary = self.binaries / f"{candidate}.server"
        sha_flags = ["--base-sha", base, "--candidate-sha", candidate]
        with (self.evidence / f"{name}-docker.log").open("wb") as log:
            process = subprocess.run([
                "docker", "run", "--rm", "--network", "none", "--read-only", "--pids-limit", "512",
                "--cap-drop", "ALL", "--cap-add", "CHOWN", "--cap-add", "DAC_OVERRIDE",
                "--cap-add", "KILL", "--cap-add", "SETUID", "--cap-add", "SETGID",
                "--security-opt", "no-new-privileges", "--env", "TMPDIR=/scratch", "--volume", "/scratch",
                "--env", "GITHUB_RUN_ID", "--env", "GITHUB_RUN_ATTEMPT", "--env", "GITHUB_WORKFLOW_SHA",
                "--mount", f"type=bind,src={CONTROL / 'scripts'},dst=/harness,readonly",
                "--mount", f"type=bind,src={self.binaries},dst=/binaries,readonly",
                "--mount", f"type=bind,src={self.evidence},dst=/evidence",
                IMAGE, "python3", "-B", "/harness/grpc_latency_gate.py", *sha_flags,
                "--baseline", f"/binaries/{base_binary.name}", "--candidate", f"/binaries/{candidate_binary.name}",
                "--probe", "/binaries/probe", "--seconds", str(self.seconds), "--server-uid", str(SERVER_UID),
                "--output", f"/evidence/{name}",
            ], stdout=log, stderr=subprocess.STDOUT, check=False)
        rows = verify_result(self.evidence / name, base, candidate, process.returncode, {
            "binaries": {"baseline": gate.digest(base_binary), "candidate": gate.digest(candidate_binary)},
            "probe_sha256": gate.digest(self.probe),
            "driver_sha256": gate.digest(CONTROL / "scripts/grpc_latency_gate.py"),
            "shared_driver_sha256": gate.digest(CONTROL / "scripts/api_latency_gate.py"),
            "workload": grpc_gate.PROFILE,
            "phases": list(gate.PHASES), "roles": list(gate.ROLES), "operations": list(grpc_gate.OPS),
            "rounds": gate.ROUNDS, "interval_ms": grpc_gate.INTERVAL_MS, "server_uid": SERVER_UID,
            "samples_per_api_and_role": self.seconds * 1000 // grpc_gate.INTERVAL_MS,
            "ratio_percent": gate.LIMIT_PERCENT,
            "absolute_floors_ms": {str(p): floor for p, floor in gate.FLOORS_MS.items()},
            "noncommit_floor_percent": grpc_gate.NONCOMMIT_FLOOR_PERCENT,
            "baseline_noncommit_max_percent": grpc_gate.BASELINE_NONCOMMIT_MAX_PERCENT,
        })
        return rows


def run_pr(args, runner):
    verify_checkout(args.baseline, args.base_sha)
    verify_checkout(args.candidate, args.candidate_sha)
    match os.environ["GITHUB_EVENT_NAME"]:
        case "pull_request":
            parents = git(args.candidate, "show", "-s", "--format=%P", "HEAD").split()
            if parents != [args.base_sha, validate_sha(os.environ["PR_HEAD"])]:
                raise ValueError("Expected a test merge of the event's base and PR head")
        case "merge_group":
            if args.candidate_sha != validate_sha(os.environ["QUEUE_HEAD"]):
                raise ValueError("Checkout does not match the merge group")
        case _:
            raise ValueError("Expected a pull request or merge group")
    runner.build_server(args.baseline, args.base_sha)
    runner.build_server(args.candidate, args.candidate_sha)
    rows = runner.compare(args.base_sha, args.candidate_sha)
    publish(grpc_gate.format_rows(rows))
    return int(any(row["regression"] for row in rows))


def first_parent_window(repo, main, base, head):
    line = git(repo, "rev-list", "--first-parent", validate_sha(main)).splitlines()
    head_at, base_at = line.index(validate_sha(head)), line.index(validate_sha(base))
    if not 1 <= base_at - head_at <= 32:
        raise ValueError("Expected a window of 1 to 32 first-parent transitions on main")
    return list(reversed(line[head_at:base_at]))


def pr_boundaries(commits, associations):
    """Keep the last commit of a contiguous rebase merge as the PR boundary."""
    positions = {sha: i for i, sha in enumerate(commits)}
    boundaries = []
    for i, sha in enumerate(commits):
        merged = [pr for pr in associations[sha] if pr["base"]["ref"] == "main" and pr["merged_at"]]
        exact = [pr for pr in merged if pr["merge_commit_sha"] == sha]
        if len(exact) == 1:
            boundaries.append((sha, exact[0]["number"]))
            continue
        if not exact and len(merged) == 1:
            pr = merged[0]
            terminal = pr["merge_commit_sha"]
            end = positions.get(terminal, i)
            if end > i and all(
                any(link["number"] == pr["number"] and link["merge_commit_sha"] == terminal
                    for link in associations[commits[j]])
                for j in range(i + 1, end + 1)
            ) and len([link for link in associations[terminal]
                       if link["base"]["ref"] == "main" and link["merged_at"]
                       and link["merge_commit_sha"] == terminal]) == 1:
                continue
        boundaries.append((sha, None))
    return boundaries


def boundary_search(base, boundaries, bad):
    """Given a known good base and bad tip, narrow the selected regression."""
    good, failing = -1, len(boundaries) - 1
    while failing - good > 1:
        middle = (good + failing) // 2
        if bad(boundaries[middle][0]):
            failing = middle
        else:
            good = middle
    prior = base if good == -1 else boundaries[good][0]
    sha, pr = boundaries[failing]
    return prior, sha, pr


def publish(text):
    print(text)
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
            print(text, file=summary)


def diagnose(args, runner):
    verify_checkout(args.history, args.main_sha)
    commits = first_parent_window(args.history, args.main_sha, args.base_sha, args.candidate_sha)
    checkout = args.scratch / "historical-source"
    subprocess.run(["git", "clone", "--shared", "--quiet", "--no-checkout", str(args.history), str(checkout)],
                   check=True)

    def build(sha):
        if (runner.binaries / f"{sha}.server").exists():
            return
        git(checkout, "checkout", "--detach", "--quiet", sha)
        runner.build_server(checkout, sha)

    cache = {}

    def evaluate(base, candidate):
        key = (base, candidate)
        if key not in cache:
            print(f"Measuring {base[:12]}..{candidate[:12]}", flush=True)
            build(base)
            build(candidate)
            cache[key] = runner.compare(base, candidate)
        return cache[key]

    initial = evaluate(args.base_sha, args.candidate_sha)
    regressions = {grpc_gate.signal(row) for row in initial if row["regression"]}
    if not regressions:
        (args.evidence / "diagnosis.json").write_text(json.dumps({
            "status": "NO_REGRESSION", "baseline_sha": args.base_sha, "candidate_sha": args.candidate_sha,
        }, indent=2))
        publish(f"No gRPC regression from `{args.base_sha}` to `{args.candidate_sha}`.\n\n"
                + grpc_gate.format_rows(initial))
        return 0

    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", args.repository):
        raise ValueError("Expected an owner/repository name")
    associations = {
        sha: [pr for page in json.loads(command_output(
            "gh", "api", f"repos/{args.repository}/commits/{sha}/pulls",
            "--paginate", "--slurp",
        )) for pr in page]
        for sha in commits
    }
    boundaries = pr_boundaries(commits, associations)
    (args.evidence / "pr-boundaries.json").write_text(json.dumps(boundaries, indent=2))
    # Localize the most consistently reproduced wire signal first. Scheduled
    # latency can flag the same stalled requests through client backlog.
    ranked = sorted((row for row in initial if row["regression"]),
                    key=lambda r: (-r["breached_pairs"], r["metric"].startswith("scheduled"),
                                   -regression_strength(r), grpc_gate.signal(r)))
    selected = grpc_gate.signal(ranked[0])

    def regressed(rows):
        return any(grpc_gate.signal(row) == selected and row["regression"] for row in rows)

    prior, culprit, pr = boundary_search(
        args.base_sha, boundaries, lambda sha: regressed(evaluate(args.base_sha, sha)),
    )
    # Even when the original window was just one PR, use an independent run
    # for confirmation rather than counting the initial measurement twice.
    confirmation = runner.compare(prior, culprit, confirm=True) if (prior, culprit) in cache else evaluate(prior, culprit)
    confirmed = regressed(confirmation)
    finding = {
        "signal": selected, "last_good": prior, "first_bad": culprit, "boundary_pull_request": pr,
        "confirmed_pull_request": pr if confirmed else None,
        "adjacent_regression": confirmed, "candidate_sha": args.candidate_sha,
        "baseline_sha": args.base_sha, "other_initial_signals": sorted(regressions - {selected}),
    }
    cause = f"[PR #{pr}](https://github.com/{args.repository}/pull/{pr})" if pr else "an unattributed main commit"
    if confirmed:
        status = f"Reproduced the selected regression across {cause}."
        finding["status"] = "CONFIRMED_PR" if pr else "CONFIRMED_UNATTRIBUTED_COMMIT"
    else:
        status = "The adjacent comparison did not reproduce the selected regression."
        finding["status"] = "INCONCLUSIVE"
    (args.evidence / "diagnosis.json").write_text(json.dumps(finding, indent=2))
    publish(f"### gRPC latency diagnosis\n\n{status}\n\n"
            f"- Signal `{' / '.join(selected)}`\n"
            f"- Previous boundary `{prior}`\n"
            f"- First failing boundary `{culprit}`\n"
            f"- Other failing rows in the initial comparison {len(regressions)-1}\n")
    return 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--seconds", type=int, default=24, choices=range(24, 121), metavar="24..120")
    parser.add_argument("--base-sha", required=True, type=validate_sha)
    parser.add_argument("--candidate-sha", required=True, type=validate_sha)
    modes = parser.add_subparsers(dest="mode", required=True)
    pr = modes.add_parser("pr")
    pr.add_argument("--baseline", type=Path, required=True)
    pr.add_argument("--candidate", type=Path, required=True)
    diagnosis = modes.add_parser("diagnose")
    diagnosis.add_argument("--history", type=Path, required=True)
    diagnosis.add_argument("--main-sha", required=True, type=validate_sha)
    diagnosis.add_argument("--repository", required=True)
    args = parser.parse_args()
    for name in ("evidence", "scratch"):
        setattr(args, name, getattr(args, name).resolve())
    started = time.monotonic()
    try:
        runner = Runner(args.evidence, args.scratch, args.seconds)
        return (run_pr if args.mode == "pr" else diagnose)(args, runner)
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as exc:
        print(f"gRPC latency CI inconclusive: {exc}")
        if args.mode == "diagnose" and args.evidence.is_dir():
            (args.evidence / "diagnosis.json").write_text(json.dumps({
                "status": "INCONCLUSIVE", "baseline_sha": args.base_sha, "candidate_sha": args.candidate_sha,
                "error": str(exc),
            }, indent=2))
        return 2
    finally:
        print(f"Runner elapsed {time.monotonic() - started:.1f}s")


if __name__ == "__main__":
    raise SystemExit(main())
