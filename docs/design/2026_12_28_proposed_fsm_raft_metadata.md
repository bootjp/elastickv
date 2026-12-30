# Centralize access to Raft control metadata in the FSM

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Current metadata capability

The learner paths already obtain Raft control metadata through a private
accessor. Generalize its name and location so bootstrap, recovery, learner
and migration code use one lookup on the current FSM store. Return the
metadata interface and its support flag. Keep the stronger atomic learner
apply interface separate. Never cache the store across restores.

## Error boundaries

An absent reader can mean that an optional query has nothing to report.
A required receipt, bootstrap action or guarded apply must continue
rejecting an unsupported store. Preserve each caller's error choice,
check order and metadata reads. Do not merge the separate migration
readiness and control metadata interfaces. No record or wire format changes.

## Verification

Check supported, masked and replaced stores. Exercise optional and required
operations, including the learner paths from the earlier accessor. Run
bootstrap, recovery and migration tests under the race detector, followed
by the scheduled Jepsen stress suite.
