# Prioritize related appends when checking Redis EXEC lengths

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Problem

[Scheduled Redis run 52005811647](https://github.com/bootjp/elastickv/actions/runs/52005811647/job/160796409127) returned `:unknown` for the EXEC length witness. The 3,202-event history replays as inconclusive even with ten times the usual candidate budget. In one prefix, adding event 2626 changes the result from true to unknown. An earlier uncertain transaction can still take effect after its reply. Trying unrelated uncertain writes before the next required observation can consume the search budget.

## Decisions

Use the existing priority callback of `history-windows/serial-witness` for append histories with EXEC lengths. Keep finite-deadline actions first. Among eligible optional transactions, try those appending to any key of the earliest mandatory transaction before unrelated ones. Keep stable order within a rank. Derive the key set from that transaction once per search state. Rank the entire transaction even when it touches several keys.

The priority function cannot admit, reject, split or drop an action. The checker retains its original candidate budget, real-time eligibility, atomic transitions, read and length checks, prefix pruning and treatment of partial replies. Exhaustion still yields `:unknown`. A different search order can change which histories are conclusive under a finite budget. Histories without EXEC lengths, including DynamoDB condition checks, keep the existing order. No server, workload, CI configuration or storage changes.

## Verification and rollback

Reproduce the search limit with unrelated uncertain appends and a mandatory append needing one specific predecessor. Cover impossible lengths, conflicting observations, backtracking and exhaustion. Compare with unprioritized exhaustive search on small histories, run the Jepsen unit suite and replay the unmodified failure history. Retain other inconclusive inputs as controls. Run the scheduled stress workflow on this branch and retry the original job on its own commit separately.

Reverting this change restores the original search order without any data or artifact migration.
