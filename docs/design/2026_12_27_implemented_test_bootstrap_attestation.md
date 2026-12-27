# Exercise the operator attestation path after offline bootstrap migration

Status: Implemented
Author: bootjp
Date: 2026-12-27

## Problem

The single-member, three-member and encrypted restart tests previously
verified local preparation and signed the evidence themselves. All three
could pass even if the operator signed a different nonzero digest. Only
these tests used the context-free offline options wrapper. The operator
already passed a context to the underlying builder.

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

The cluster bootstrap and related restart tests passed under `-race`.
A temporary Go overlay substituted the manifest's data digest for the
durable proof digest at the operator signing call. With the overlay,
`TestBootstrapEnablementLegacyDataToProtectedDataReady` passed before the
change and failed at the proof comparison in `attestMigratedMember` after
the change. The overlay was only used for this check.
