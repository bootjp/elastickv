# Resolve configuration observers on the selected FSM

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Choose the observer from the relevant state machine

Use a single private lookup that takes the state machine selected by the
caller and returns the optional `AppliedConfigurationAware` interface
with its support flag. Pass the configured machine at startup, the live
machine during operation, or the specific restoration candidate under
examination. Do not store the observer on the engine.

## Invariants and verification

Keep the existing synchronization and ordering of configuration
observation, index checks, persistence and recovery. In particular,
missing support and a supported observer with a zero index are distinct.
Keep required and optional behavior at the existing call sites.

Test replacement of the live state machine, independent candidates,
missing support and configuration index handling. Run membership, learner,
snapshot and recovery tests under the race detector, then the scheduled
Jepsen stress workloads.
