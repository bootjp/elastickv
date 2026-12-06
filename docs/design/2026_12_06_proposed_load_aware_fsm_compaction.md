# Load-aware FSM compaction

Status: Proposed
Author: bootjp
Date: 2026-12-06

A replicated leader currently waits 30 minutes before its first compaction
visit and after each visit. A time-budget expiry also imposes a 30-minute
backoff. On a realistic dataset, a visit often checkpoints only a small part
of the keyspace. Observed leader checkpoints were about 30 minutes apart
while followers advanced every few minutes. The fixed wait dominates the
time to reach the end of the scan and can keep the retention floor stale
even while the node has spare capacity.

Use CPU and I/O pressure to decide whether to continue, shorten, or defer a
visit. Allow a quiet leader to resume promptly while using stricter
admission thresholds and a shorter budget to protect foreground requests.

## Compaction scheduling

- Recheck eligible Raft groups every minute. Let the leader run on the same
  cadence with a 500 ms maximum work budget per visit. Followers retain a
  5-second maximum. Retry a time-budget expiry on the next visit by default,
  subject to the same admission checks. Explicit cooldown and timeout backoff
  options continue to take precedence when configured.
- On Linux, use the maximum measured 10-second CPU and I/O stall percentages
  (`some avg10` from PSI) across the node and the process cgroup where available.
  Pause a leader visit at CPU pressure ≥10% or I/O pressure ≥3%. The follower
  limits are 25% CPU or 10% I/O. At half of either limit halve the visit budget.
  If either signal is unavailable, use at most half the normal budget and
  continue to enforce any signal that is available. PSI measures time spent
  waiting for a resource, so a busy node that still has capacity can do work.
- Continue to enforce Pebble L0 and compaction debt limits. Between slices,
  yield when the Raft term or role changes, or when local apply falls behind.
  The next visit selects the policy for the new role.

## Safety and verification

The scheduler does not change the retention window, pin checks, delete scope,
cursor persistence, or the rule that reaching the end of a scan commits the
pending watermark. Its I/O and CPU checks run outside the request and Raft
apply paths. Verify the old pending scan resumes with the same storage tests,
and exercise quiet, moderately loaded, and overloaded leaders and followers,
missing PSI, timeout retry, and role transition in scheduler tests.

During rollout compare the checkpoint rate, committed retention floor,
node and cgroup PSI, foreground request p95, and Raft apply lag across roles.
The thresholds are starting values and should be evaluated with these
signals under sustained foreground traffic.
