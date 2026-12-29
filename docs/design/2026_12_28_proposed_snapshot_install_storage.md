# Use one native storage lookup for snapshot installation

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Authenticated snapshot activation

The incoming snapshot path detects an authenticated activation and then
looks up native storage a second time to read its receipt. Have one typed
lookup return the native storage or journal that satisfied the existing
activation predicate. Use that same object when checking the candidate.
The separate quick check in snapshot preparation must use the same
predicate and keep its current timing.

## Other storage users

Share the concrete storage type check across the existing persistence
interfaces, returning both the native pointer and type-match flag. Keep
all decisions about unsupported storage in their original callers. Avoid
caching storage on the engine or retaining it across disk replacement.

## Boundaries and verification

A non-native backend, missing journal and zero activation index continue
to mean that the optional check does not apply. Once authentication is
present, a missing reader, failure, absent identity or mismatch must
reject the candidate. Preserve all receipt comparisons, snapshot locking
and publication order. The mandatory native requirement for installation
and the failure policies for WAL saving, replay and purging stay separate.

Exercise those cases, a matching activation and optional versus required
storage operations. Run the snapshot and
recovery tests with the race detector and the scheduled Jepsen workloads.
