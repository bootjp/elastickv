# Attribute read stalls to Raft and storage phases

Status: Proposed
Author: bootjp
Date: 2026-12-29

## Measurements

Use a node-scoped Prometheus histogram with four fixed phase labels. Time each
live read from submission through ReadState processing (including queueing)
and each applied read from that point until the owner releases it for
publication. Canceled requests may complete only the first phase. Measure
normal pipeline apply execution and synchronized journal readback separately
per operation, including errors. These distributions overlap across workers.
Do not add their quantiles or infer end-to-end latency from them.

## Safety and cost

Pre-bind all series at registry creation. Exclude group IDs, keys and request IDs.
Use monotonic elapsed time. No persistence or admission decisions depend on
observations. Keep verification of both previous and next WAL witnesses.
The previous digest covers a length-prefixed segment. An append changes the
prefix and a cached state would also miss subsequent disk corruption. Retain
the shared-prefix single read until an alternative has recovery evidence.
Use these metrics to distinguish verification cost from waits for application,
then compare client latency under populated and fresh workloads.

## Validation

Check phase names, batch cancellation, duplicate ReadStates and delayed
application. Run the engine and registry tests with the race detector.
