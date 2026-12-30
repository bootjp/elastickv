# Preserve standard SQS batch results across retries

Status: Proposed
Author: bootjp
Date: 2026-12-26

## Problem

For #931, the first SendMessageBatch transaction may have landed even
when a leader change makes dispatch return a retryable conflict. Stable
message IDs keep retries on the same keys. Rebuilding the request from
a newer read can still overwrite a consumer's receipt or reinsert a
deleted message. Changing queue attributes can also turn a committed
success into a validation error on the retry.

## Decisions

Add an opt-in mode for the standard queue path only. Build each batch
once per fresh fenced read. Keep its dispatch voucher, mutations and
per-entry successes and failures through outcome resolution. Include
each accepted data key in the read set alongside queue metadata and
generation. Invalid entries never dispatch. Keep FIFO deduplication,
throttling and the public response types intact.

Pin the observed route version before the initial read. Require a stable
route through dispatch and outcome resolution. Issue a receipt only
when the node leads the primary key's group and the group has the
transaction-attempt activation marker. Pass the pinned version to the coordinator. Allocate a timestamp
after the read through the configured TSO or fenced HLC. Use a unique
V4 transaction-attempt ID for each fresh plan.

After an ambiguous retryable result, check the exact V4 receipt on the
original owner at the original commit timestamp. Check the route before
and after that read. A match proves the transaction landed and allows
returning its original results, including any partial failures. This is
the same proof needed for option 2 in #931. Reading it directly avoids
a second Raft proposal with PrevCommitTS and handles a later batch
replacing the latest receipt. Never infer success from the message keys.
A first proposal can silently fall back to a legacy write after the local
activation check. Missing proof therefore requires an unknown outcome.

Only a definitive rejection of the entire attempt permits a fresh plan
and revalidation of current attributes. An unknown outcome takes
priority over any simultaneous conflict. Do not issue a second write
while resolving an uncertain result. Surface an unknown outcome if a
route change or loss of leadership prevents confirmation. Keep bounded
retry and backoff. A lost HTTP response and a second client request
are outside this in-process guarantee.

## Rollout and cost

Default off. Enable with `ELASTICKV_SQS_ONEPHASE_DEDUP=1` or a server
option after the cluster supports one-phase receipts. Keep admission
checks at the Raft owner. An inactive group can accept a first legacy
write, with no blind replay on ambiguity. When the HTTP ingress leads
the default group but the SQS group has another leader, use this same
legacy path through the existing proxy. Leave the commit timestamp to
the coordinator and do not check remote activation on the ingress.
Disabling the option returns new requests to the existing stable-key
path. No Raft format or snapshot changes are required.

The existing V4 receipt key follows the route. Standard SQS currently
shares a route, so opting in may increase write contention. If the exact
receipt version is unavailable the fallback is an unknown outcome.
Changing receipt identity across mixed binaries is outside this
adapter change.

## Verification

Exercise a landed first dispatch followed by receive, delete, or a
smaller maximum message size. Also cover a rejected first dispatch,
per-entry failures, retry chains, fences, leadership and capability
loss during first dispatch, route transfer, superseded receipts, mixed
conflict and unknown errors, Phase D vouchers, the default-off path
and FIFO. Run adapter and server tests, race checks, lint, and the
Jepsen stress suite. Exercise the opt-in path separately because the
default workflow preserves the deployment default.
