# Synchronous Raft Inflight Byte Window

## Status and Evidence

Proposed additional design following the failed R14 acceptance run. The run
calibrated Fresh at 248/s passing and 256/s failing, then froze 198/s. Three
comparison pairs had no UNKNOWN. Pair 03 Fresh recorded 22362 successes,
1397 UNKNOWN, 1401 deadline misses, zero unsent and p99 925.6 ms. Its 30-second
all-voter drain failed; hot was not run. The complete prefix is retained as
failed evidence. No adoption retry or relaxed deadline is authorized by this
proposal. No claim is made that every prior hot failure has been explained.

Anonymous window counters show about 1 GB received by the lagging follower
versus about 33 MB by the other follower. All three processes later recovered
at the same term/configuration and converged indexes. These totals do not
measure queue occupancy, identify the first disk pause or prove duplicate
ranges. Passive post-failure profiles are derivative diagnostics, not original
acceptance profiles or a performance pass.

Source inspection identifies a separate bounded-work gap: synchronous RawNodes
set a 1024-message inflight count and a 1 MiB message target, but leave upstream
MaxInflightBytes at zero (unlimited). One advancing AppResp can refill a lagging
peer's window within RawNode.Step. Protected Step holds the current arbiter and
peer-receipt scopes across that call. Ready cloning follows on the same owner.
Per-destination transport workers do not prevent this shared-owner work from
delaying another peer's genuine ACK. The asynchronous path already configures
its own byte window and budgets; it is not changed here.

## Decisions

1. Set per-peer MaxInflightBytes to max(8 MiB, effective MaxSizePerMsg) on
   synchronous RawNodes using
   the upstream Raft facility, without changing the existing message count,
   message target, ingress capacities or dispatch lanes. This is an initial
   conservative owner-work budget, not a value inferred from cumulative traffic.
   Normal runtime message targets remain 1 MiB, giving an 8 MiB window. Raising
   a custom finite message target raises this floor: upstream rejects a byte
   window smaller than its message target even before replication starts.
   Do not change the asynchronous
   path's existing 128 MiB window or its storage/dispatch budgets.
2. This bounds an inflight refill opportunity, not all retained bytes. Upstream
   checks fullness before adding a message, so allow one legal-message overshoot.
   A legal single entry larger than the target/window must still make progress.
   Explicit custom message targets affect the window and overshoot; an explicit
   unlimited message target remains outside the bounded-default claim. Preserve
   those opening semantics. Do not claim a universal
   8 MiB message or heap limit or introduce a new RawKV value-size limit.
3. Keep each original message, receipt/native check, FIFO, failure feedback,
   WAL sync, individual ordered apply and ACK. Never drop previously accepted
   data, synthesize an ACK, share a positive authority observation, or reopen an
   expired scope. Quorum and read semantics do not change.
4. Do not treat this as a hard dispatch-queue memory bound across Probe resets
   or active/queued copies. If a lagging peer still monopolizes dispatch-owned
   bytes, a separate pre-clone aggregate/per-peer/control reservation design is
   required, with accounting through final release and liveness under refusal.
5. Preserve all-member capability queries and their per-caller freshness. This
   proposal neither shares/caches their observations nor removes native scope
   serialization. Distinguish that path from the independent A+C quorum path.

## Red-Capable Validation Before Adoption

Use real synchronous protected engines/RawNodes, current receipts from normal
peer reconciliation, normal gRPC ingress and production dispatch workers.
Use real WALs and coordinator-produced Fresh frames for end-to-end progress.
Do not insert/dequeue production channels by hand, edit Match/Next, fabricate
ACKs, or bypass revocation to obtain a passing queue count.

- Separate matched no-fault, lagging-follower Save-held and response-transport-
  held schedules. No ACK may escape the held Save. Test the independent healthy
  quorum's commit/read progress separately from Fresh capability admission.
- Accumulate a suffix larger than the byte window plus one message through the
  healthy quorum. Use a genuine pre-delivery Append failure to enter Probe,
  then release a genuine lagging-peer response while a genuine healthy ACK is
  pending. Count emitted and pre-clone bytes in one owner turn and the event
  order before the healthy ACK advances. The old configuration must exceed the
  proposed bound in a behavioral RED; compile failure is not evidence.
- Require the candidate bound, healthy quorum progress, FIFO accepted delivery
  and eventual lagging-peer catch-up. If only byte counts improve but the
  healthy peer still waits, do not claim that the interference is resolved.
- Exercise partial ACK, already-covered delayed failure, genuine missing suffix,
  receipt revocation between queue and Step, term change during held Save,
  pre/post-write Save errors, maximum legal entry and shutdown. Stale receipts
  cannot advance Match; failed Saves emit no ACK; reservations must retire.
- A synchronous configuration with a 16 MiB message target must still open and
  replicate. Separately, with the default 1 MiB target, a legal single entry
  larger than the 8 MiB window must be acknowledged and permit the following
  entry to commit. Check asynchronous configuration remains unchanged.
- Audit every RawNode factory/configuration caller and affected tests. Run normal
  and race regressions, five separate review lenses, latest-HEAD review, all CI,
  unchanged CAS/ZSet stress and the original primary/hot acceptance criteria.

The production patch may proceed only after design review. If the fixture cannot
reproduce the refill mechanism, or diagnostics identify a different first wait,
record that limitation and revise the design instead of manufacturing an ACK
schedule or presenting a finite counter as a performance result.
