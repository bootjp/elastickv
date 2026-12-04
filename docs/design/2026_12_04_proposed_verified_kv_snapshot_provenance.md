# Verified native KV snapshot provenance

Status: Proposed
Author: bootjp
Date: 2026-12-04

## Problem and fault model

The native snapshot index, transport checksum, and Pebble applied marker do
not prove that the rows contain the committed history. A legacy receiver can
install rows through 9 at snapshot index 10, stamp its marker as 10, and later
export the same stale CAS value at index 11 with a valid checksum. Reapplying
slot 10 to that receiver is not a repair: the FSM may skip it as already
applied. This design assumes crash faults and authenticated members, not
arbitrary forged signatures or Byzantine quorum members. A successful
`WAL.Sync` precedes durable FSM apply and every dependent response.

## Trusted generation

An existing DB generation is not trusted merely because it has an applied
marker. A group becomes trusted only by replaying a complete, canonical
committed history into a fresh DB from independently known genesis, or from
an earlier verified immutable checkpoint plus every committed suffix entry.
Replay checks lineage, slot term, configuration, continuity, commit, and all
normal, control, and scalar effects. A separate, independently authenticated
full-state digest at the same cut could also establish equality, but is not
part of the first implementation. Never initialize the cursor from the
maximum of snapshot index and a local marker. A stale generation cannot
become trusted through a fresh capture or a larger marker.

The owner advances the verified apply cursor only after the contiguous
committed prefix has finished. It binds that cursor to the current DB
generation and verified base. External rebase, untracked direct writes,
replacement, or unsupported backing invalidates it. At `S`, the owner pins
the exact KV image under apply serialization: strictly decode the existing
marker, reject malformed or ahead values, synchronously set it to `S`, and
acquire the immutable Pebble view before releasing `applyMu` and `dbMu`.
Freeze HLC ceiling, encryption checkpoint, cutover and configuration in the
same owner turn. The SST-to-stream fallback uses this same pin. Hashing and
serialization run off the Raft owner. The current non-strict marker reader,
`max(existing,S)` setter, and separate capture call do not establish this
operation.

All native KV capture sites require an owner-issued verified cut carrying the
DB generation, base, `S`, slot term, ConfState and actual configuration index.
For a configuration entry, issue the cut after the preceding prefix and the
entry's FSM/control effects complete, before checkpoint publication; advance
the public apply cursor after publication succeeds. Compose the protected
wrapper and delegate indexed capture through `LeaderRoutedStore` to its
backing store. An unindexed `Snapshot()` or unsupported backing cannot mint a
verified statement. Fence untracked writers across generation validation and
pin acquisition.

## Portable capture and local recovery evidence

A versioned detached statement binds domain `elastickv/kv-checkpoint/v1`,
cluster incarnation, group, verified base, source member/key ID, cut index,
term of that slot, ConfState and configuration index, byte length, and
SHA-256 of the complete KV envelope and body. The statement is produced only
from the verified pinned capture after export succeeds; no general
sign-arbitrary-digest RPC exists. Protected groups reuse provisioned member
signing keys and independently pinned public keys with this new domain. The
existing activation certificate does not attest the KV body. An ordinary
group without independently trusted member keys cannot authenticate a
foreign statement solely from its peer address or from a key supplied by
the incoming snapshot. It must verify through independent reconstruction or
be provisioned with an authenticated member-key binding.

Carry the canonical statement and exact inner payload in one versioned frame
through inline transport, file-token transport, normalization, re-export and
cold open. Under the crash-fault model one verified producer suffices. The
receiver authenticates that producer's key and authority for this lineage,
group and configuration against independently provisioned trust and verified
membership evidence applicable at `S`. Match the signed cut, slot term and
ConfState to the selected descriptor, check the configuration index, and
reject conflicting retained committed history. Retain the trust anchor across
compaction. The portable three-voter positive case uses a stable,
independently established configuration eligible for compaction: two voters
compact while the third is offline, and on return it verifies the frame with
its own trust anchor and WAL identity. Existing activation, reservation and
encryption checks still apply.

At verified creation or migration, durably establish a receiver-local
incarnation bound to the canonical WAL generation. A keyless member records
its own verified captures under that binding before compaction and can restore
them with every peer down. A member missing that checkpoint requires
independent reconstruction or a previously authenticated signer binding. If
both are unavailable, refuse foreign catch-up and report missing evidence.
Never bootstrap an incarnation's trust from empty WAL metadata, an adjacent
DB or an incoming record. Persist a receiver-local record with its own WAL
identity/incarnation,
selected descriptor and cut, statement hash, exact payload hash, and staged
DB generation. Source and receiver have distinct node-bound WAL identities.
The immutable checkpoint and evidence outlive pending-install retirement.
Old binaries must not write a verified generation after capability rollout.

## Acceptance and crash order

Validate before an installing `Step`, normalization `SaveSnap`, candidate
WAL selection, live DB swap, or any dependent ACK. Pin and fully verify the
actual stream or SST bytes once into a private native stage. Stream images
must contain one exactly eight-byte applied marker equal to `S`; reject a
duplicate, missing or malformed marker. At nonzero `S`, SST validation
requires the manifest to declare the marker present at `S` and an
independently read, exactly eight-byte ingested row equal to `S`; agreement
between two missing markers is not acceptance. Reject malformed or trailing
data. A present KV envelope with an empty inner stream follows private
staging and fails the missing-marker check before publication. Bind the
verified stage and evidence to the selected snapshot term, configuration,
WAL generation and payload identity; recheck that binding at publication.

Sync the payload, statement, staged DB and pending record before publishing
the descriptor and its directory. Select the WAL and HardState durably, then
swap the verified DB with recoverable predecessor and sync the parent. Only
after configuration/control recovery and committed apply may readiness or
the original dependent native response be released. Ambiguous persistence
or failed apply releases no ACK and retains evidence. Sync and async ingress,
including later Ready pages, use the same gate. Receive-side marker bumps
cannot certify an unverified image.

Cold open first identifies the exact durably selected canonical WAL snapshot
descriptor read-only under the stable root and DB lifecycle locks. If the
predecessor is selected, recover its verified checkpoint and committed tail.
If the candidate is selected, complete that candidate from its verified stage
or retained immutable payload across either DB rename. On every v1 cold open,
including after pending retirement, restore the selected verified immutable
checkpoint into a fresh generation and replay `S+1..HardState.Commit` before
readiness. Verify before writable repair, normalization, sibling retirement,
pending restore, skip decisions or startup cursor seeding. A selected but
unprovable candidate refuses open and preserves both histories. It never
falls back to an older descriptor because that one happens to open. A
nonzero metadata-only cut is rejected for live install and admitted on cold
open only with a separately retained, independently verified exact local
checkpoint, including header/control state and WAL binding. Ahead-of-snapshot
skip is deferred. Zero-index fresh join requires a fresh generation.

## Legacy migration

Before compacting old history, preserve a verifiable base and the full
committed suffix. Reconstruct on an upgraded source, produce a verified
checkpoint, and verify it on another upgraded member before releasing the
old checkpoint or log. A clean three-voter group with authenticated member
keys must then survive complete compaction and simultaneous restart; an
offline voter must be able to catch up from a properly signed portable
checkpoint. For every unproved legacy image, including `M=S`, `M<S`, and an
absent marker, v1 installs a fresh reconstruction through `S` or an
independently verified checkpoint at `S`. Reconstruction starts from
independently known genesis, including bootstrap configuration at index 1,
or a verified immutable base and complete canonical committed suffix. Verify
before legacy restore/offload. Reuse by logical equality and in-place no-op
gap upgrades are deferred. A group whose old base and history
are already lost and for which no independently verified source or digest
exists cannot be automatically repaired. Report the missing cut/range and
preserve its bytes for operator recovery. Do not promote majority agreement
among replicas that may have copied the same poisoned image into a base.

## Required integration and verification

All six native `captureSnapshotAt` callers must use the verified cut. KV
`Snapshot`, the owned store capture, sync and async receive, ordinary and
protected cold open, early handoff, legacy offload and external rebase must
be audited. TSO retains its
separate indexed scalar/control and allocation-floor checks. Encrypted KV
retains cutover, writer-registry, activation and committed-tail checks before
epoch bump or write wiring.

The first failure-first test commits CAS `A -> B` at 10, constructs rows
through 9 stamped as 10, then recaptures at 11. Both stream and SST,
inline and file-token, sync and async receive must refuse it before WAL
selection or ACK, even after two cold opens. Pair each refusal with a clean
`B` image from that same committed history and a separately reconstructed
history with a genuine no-op slot 10 and its own expected value and versions.
Check historical versions, wrong
signer/lineage/term/configuration, malformed marker, `S+1` racing capture,
SST fallback, and kills at each proof, descriptor, WAL and DB sync/rename.
Include a second crash during recovery and after pending retirement. Verify
the selected cut, CAS value and version history, and absence of premature
ACK on every lane.

Adoption requires passing the original CAS primary and hot gates under the
existing dedicated-host protocol. Run ten alternating matched pairs at the
frozen 80% calibrated rate, with 30-second warmups, 120-second decision
windows and the one-second scheduled-arrival deadline. Require the paired
upper successful-p99 ratio <=0.90 primary and <=1.05 hot, lower
successful-throughput ratio >=0.95 in both, zero UNKNOWN and <=1% combined
misses and unsent work in every decision arm, and >=1,000 successes per
evaluated p99. Apply the original rerun, drain and evidence rules. A failed
or inconclusive gate defers adoption. Measure pin duration, sync latency,
temporary disk and restart time alongside that gate.
