# Fenced Read Floor Error Identity

## Status and Scope

Proposed corrective integration for single-key MVCC CAS acceptance. This is
not a claim that the normal-operation hot-key performance gate has passed.
The latest multi-group Redis fence GC CI recorded a three-append EXEC with
three `tso` error slots during an intentional leadership transfer. The saved
history lacks the underlying Go error, so it does not prove that this particular
EXEC took the path below or establish its outcome.

Source inspection identifies a reproducible error-propagation defect:
`GroupCommittedTimestampFloor` formats a ReadIndex rejection with `%v`, retaining
only `ErrTSOCommitFloorUnavailable` as a typed cause. During transfer, an old
leader can still report leader while ReadIndex returns
`raftengine.ErrLeadershipTransferInProgress`. The existing Redis error mapper
recognizes this sentinel as an EXEC-level `NOTLEADER`, but cannot recognize it
after the floor wrapper erases its identity. A proxy can then reconstruct the
unrecognized EXEC error as one error per queued command.

## Decisions

1. Preserve floor-unavailable classification and the isolated, typed or
   CockroachDB-marked leadership-transfer rejection across the local
   leader-fenced floor boundary. Other ReadIndex failures retain their existing
   floor-only error path; identical error text is not authority. Return no
   floor or target proof on failure. Never substitute a local follower watermark
   or another healthy group's watermark. Mixed, ambiguous causes must not
   acquire a transfer-only classification.
2. Retain the existing EXEC-level error mapping and proxy terminal handling.
   Prove the complete producer-to-proxy path with the actual typed transfer
   rejection. Preserve genuine mixed EXEC arrays, including WRONGTYPE slots.
3. Do not add mutation retries or classify a submitted operation as uncommitted.
   A failure preparing a later reuse attempt does not resolve an earlier
   attempt. On timestamp-allocation failure while preparing an existing EXEC,
   list-push or XADD reuse attempt, return outcome-unknown, preserve the prior
   start/commit timestamp and write set, and perform no further mutation
   dispatch. Lost responses and post-submission leadership changes remain
   indeterminate. The Jepsen checker and recorded histories stay unchanged.
4. Do not change native admission, session/receipt generation validation,
   per-operation revocation, timestamp ceilings, or WAL sync -> apply -> ACK.
   No positive authority cache, early ACK, or new success fast path is added.
5. Audit every caller and error classifier affected by retaining an error cause,
   including gRPC status precedence and global/keyed/startup floor consumers.
   Raw watermark cancellation/deadline precedence must not change. At the local
   TSO term-initialization boundary, project the new dual-identity data-group
   transfer failure back to floor-only classification: it is not a TSO leader
   routing rejection and must not enable a new reservation retry. Remote group
   echo and leader-fenced validation remain unchanged.

Independent design review identified two reasons for this narrower scope:
retaining arbitrary causes changes watermark RPC status and retry behavior;
even the transfer mark can activate TSO routing retries. It also identified
the existing reuse-allocation return sites where a later preparation failure
cannot resolve the earlier operation. These corrections are part of this
proposal before implementation.

## Validation

- Reproduce loss of the transfer sentinel with a leader-shaped engine whose
  ReadIndex rejects during transfer. Require both error identities, zero floor,
  no target proof, and no help from a healthy unrelated group.
- Require untyped same-text errors and mixed/ambiguous errors to stay outside
  transfer classification. An internal ReadIndex deadline with a live caller
  must retain the existing key-free Unavailable watermark reply. A data-group
  transfer during local TSO term initialization must perform one floor attempt
  and zero reservations, not trigger a new TSO routing retry.
- Exercise first-attempt EXEC with three RPUSH commands and the real floor
  failure. Require zero mutation dispatches and one top-level NOTLEADER through
  the proxy, not three fabricated error slots. Genuine mixed success/error arrays
  must retain their original shape.
- Exercise post-submission loss and a later reuse-preparation failure. Preserve
  unknown outcome, original attempt identity and no fresh mutation replay.
- Run focused normal/race tests, five separate review lenses, latest-HEAD review,
  all CI including single/multi Redis GC, and unchanged CAS/ZSet stress.
- Only then perform the original independent primary/hot performance acceptance
  with unchanged workload, deadlines, calibration, thresholds and full histories.
  A protocol-shaped error correction alone is not a performance acceptance pass.

## Non-Goals

No successful-completion guarantee across a transfer, read-only successor lookup
retry, blanket retry of TSO errors, changes to the timestamp oracle's responsibility,
or relaxation of uncertainty handling is included. A successor-lookup retry needs
its own design and revocation/deadline evidence if later measurements require it.
