# Exercise the operator attestation path after offline bootstrap migration

Status: Proposed
Author: bootjp
Date: 2026-12-27

## Problem

The single-member, three-member and encrypted restart tests verify local
preparation and then sign the evidence themselves. That lets all three pass
even if the operator's attestation path signs a different nonzero digest.
Only these tests call the context-free offline options wrapper. The operator
already passes a context to the underlying builder.

## Decisions

- Use one context-aware `clusterbootstrap.BootstrapOfflineOptions` builder in
  inspection, migration, attestation and test verification. Delete the
  background-context wrapper. The builder is internal to this repository.
- In the restart fixtures, read prepared evidence under exclusive offline
  ownership, check the WAL preparation digest against the manifest and retain
  the nonzero durable proof digest. Release ownership before invoking
  `AttestBootstrapArtifact`, which acquires its own lock.
- Parse the returned acknowledgment, require the requested member and the
  independently read durable proof digest, and supply those same encoded
  bytes to activation. Preserve backup, marker, intent, restart, membership
  and data checks. The extra verification pass runs only in tests.
- Leave production migration phases, verification, signing, storage formats
  and activation rules unchanged.

## Verification

Run cluster bootstrap and the related server tests with the race detector.
As a negative control, substitute the manifest's data digest for the proof
digest at the operator signing call using a temporary Go overlay. The existing
restart fixture should miss this change and the revised fixture should reject
it. Keep the overlay out of the repository.
