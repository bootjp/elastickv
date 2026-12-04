# Finalize received snapshot recovery and bounded WAL inspection

Status: Proposed
Author: bootjp
Date: 2026-12-04

This proposal closes the independent-review counterexamples found after the
WAL-first received-snapshot and commit-only Ready designs. The pre-existing
WAL sync -> FSM apply -> native response order, revocation fence, and original
primary/hot performance gate remain unchanged. It is not authority to replace
an UNKNOWN outcome with a compare mismatch or to accept a forged image.

## Recovery invariants

* The chosen descriptor, WAL snapshot record, committed log and restored FSM
  image must describe one history. If an expected later descriptor or payload
  is unreadable, ordinary recovery must not silently fall back to an earlier
  descriptor whose retained entries may belong to a discarded history.
  The latest WAL snapshot record supplies the selected index/term binding;
  require its exact descriptor instead of using `LoadNewestAvailable` fallback.
  The descriptor's verified body binds the FSM payload. A same-cut inline to
  token normalization may change bytes but must retain the same index/term and
  full verified body semantics. A newer local checkpoint supersedes the record
  only after its descriptor name, snapshot directory and WAL record are
  durably ordered. Legacy directories use the same latest-record rule: there
  is no fabricated historical binding. Before retiring a rejected pending
  install, rewrite the canonical WAL through the atomic directory exchange
  protocol to remove its operation-owned abandoned snapshot record. Verify
  the predecessor cut, retain the old WAL through directory sync, and do not
  admit later writes while an abandoned record remains canonical. A second
  crash chooses only the canonical directory and rechecks pending. An
  older-only WAL can then select its actual latest descriptor. Before treating
  an expected descriptor as lost, check an operation-owned
  `.normalize-backup` under the stable lock, verify its index, term, payload
  and WAL identity, restore the canonical name without replacement, and sync
  the snapshot directory. Ambiguous or unowned backups refuse open. Retain
  the selected payload until a newer durable
  cut makes it unnecessary. One-shot read error and permanent absence both
  fail closed before mutation; no selector repair may rename or unlink the
  expected descriptor before this check.
* A local checkpoint descriptor is not durable merely because SaveSnap synced
  its file. Sync the snapshot directory after the name is published and before
  Release or any descriptor/WAL purge. On an ambiguous sync, preserve the old
  cut and all referenced files. Two-descriptor, multi-segment power-loss tests
  must never select a descriptor that has lost its WAL history.
* A received KV body needs an independently verified capture/applied index.
  A transport checksum and a newer Raft snapshot index do not prove that the
  rows include intervening committed CAS operations. Full restore may only
  certify S when the body covers S, or when the gap is independently proven to
  contain no FSM-changing operations. The producer must apply through S and
  persist the FSM marker at S before freezing the new snapshot image; the
  receiver validates that marker in the verified body before WAL selection.
  Marker equality alone is not provenance: an old receiver may already have
  marked stale rows at S. An upgraded producer may capture only after it has
  reconstructed from trusted genesis or a verified checkpoint plus full
  committed replay, or matched a full MVCC image digest with a quorum-bound
  digest at the same committed index. Persist provenance with WAL identity and
  selected index; local checkpoints extend it only after verified committed
  apply. A legacy store without such evidence cannot become trusted through
  recapture or a larger marker. Operator-assisted recovery must restore from
  a verified source, not the suspect rows.
  An existing image with marker below S is accepted only when an independently
  retained committed log proves every entry in the gap has no FSM or control
  effect. If compaction erased that proof, refuse the image. A rolling upgrade
  must recapture on an upgraded source while the full log is available, before
  compacting away the proof; an already compacted unsupported legacy image
  requires operator recovery from a verified source. There is no inference
  from transport checksum, term, or the receiver's discarded suffix. A no-body
  selected snapshot cannot advance a behind durable FSM marker. Stream, SST
  and metadata-only tests include an intervening successful CAS and two cold
  reopens.
* Live TSO restore may never regress an existing durable allocation floor:
  replicated allocation takes a maximum, so a lower candidate is not a valid
  same-history successor. Compare before destructive swap and reject. A cold
  private restore to an older base is separate: do not publish readiness until
  a verified committed tail reestablishes at least the durable receiver floor.
  A legacy snapshot with body marker below S needs retained committed proof
  that the gap has no scalar/control effect; otherwise fail closed and recapture
  on an upgraded source. Keep a cross-version floor-preservation fixture.
  Native protected SST validation must preserve the embedded applied marker;
  its external-rebase mode, which expects no marker, is not applicable.
* An empty-body Pebble restore uses the same staged replacement and recoverable
  backup as a nonempty restore. A killed process at either rename boundary
  must reopen with the predecessor or retry the selected candidate, never an
  absent live database with no recoverable backup.
* The live encrypted receive must apply the same cutover predicate as cold
  startup before selecting WAL: a zero incoming cutover is permitted; a
  nonzero value must match the pinned local sidecar. Ordinary full restore must inspect the
  selected image writer registry for pre-bump collision/rollback, before write
  wiring or encrypted tail replay. Receipt validation compares full entry
  identity to a retained canonical log entry or a separately verified
  committed-slot certificate binding index, term and digest, not to
  HardState's possibly later term. The existing signed ActivationCommand
  does not bind proposal term and is insufficient by itself. A compacted
  activation with neither proof refuses protected startup; upgrade records
  the slot certificate before compaction. Legacy migration compares the verified legacy commit,
  not a placeholder zero from a not-yet-selected native handle.
  The proof must be portable across voters: a certificate signed only by the
  local member cannot help a follower that was offline at activation. After
  the activation entry is durably committed, collect authenticated statements
  from a quorum of the activation configuration; each signer attests the same
  lineage, index, term, plaintext entry digest, initial policy digest and
  configuration. For joint configuration, verify a quorum on each required
  side. Publish the complete proof through a committed control entry and keep
  the activation log entry uncompactable until that publication is durable.
  Every later checkpoint that may compact either entry must carry the complete
  verified proof in its portable FSM control image. Verify the actual stream
  or SST body before releasing the compaction floor, and preserve the proof
  across local checkpoints, remote snapshots and cold reopen. An image
  omitting it cannot authorize compaction past activation.
  A receiver verifies signatures, roster, quorum and the proof's match to
  any retained activation entry; conflicting retained evidence always
  refuses recovery. The certified term cannot exceed a later selected
  snapshot term or recovered HardState term. A local certificate may cache this proof, never override
  it. If an older cluster compacted activation without either the entry or
  portable proof, automatic catch-up is unavailable and must fail closed.
  At exactly the activation index, the installed policy must match the
  receipt-authenticated initial digest and generation; later policy changes
  require separately verified committed transitions. A prepared local probe
  without `activation.bin` must still bind its signed operation identifier
  and manifest digest to the WAL's verified preparation, not merely roster.
  The portable proof also carries the authenticated activation manifest and
  source member's signed preparation binding. An offline follower without
  an optional local activation file verifies a foreign prepared row against
  the independently WAL-pinned manifest digest before applying the image;
  it does not parse an absent local file as a command. Contradictory local
  preparation still refuses recovery.
  Legacy encrypted migration inspects the verified legacy commit, applied
  marker, cutover and writer registry through every committed tail entry
  before any sidecar epoch bump, even
  when no native `wal/` exists. Startup must pass the already selected
  descriptor handle and body to registry inspection; index-only filename
  globbing can select an unrelated term. Certificate backfill reads only
  bounded committed WAL windows, never an entire unrelated suffix.
* After a received membership cut, only installed voters sending a reply in
  the current leader term could refresh a lease, but even that is insufficient
  across delayed delivery and leadership transfer. Disable the native quorum
  timestamp and coordinator cached-lease fast paths for linearizable reads in
  this change; route them through a fresh Raft ReadIndex confirmation instead.
  No heartbeat Context reinterpretation or receipt-time renewal is permitted.
  The coordinator must not extend an old fallback lease while a new
  configuration is being persisted. Keep existing counters only as diagnostics
  with no authority. This may cost read latency and must meet the unchanged
  primary/hot performance gate; failure is not license to reenable the unsafe
  shortcut. A separate reviewed challenge protocol can restore it later.
  The peer route is not voter or
  protected-session authority. Retain a removed leader's return route through
  dispatch of only the original reply after **all** batches of its advertised
  committed prefix have been durably applied, then retire it. Capture the
  follower's **actual native committed index immediately after Step** as the
  reply fence. It is bounded by the local received log: a size-limited MsgApp
  advertising commit 12 but delivering only through 10 must release its reply
  after applying 10, so the leader can send 11-12. Neither the request's
  advertised Commit nor MsgAppResp.Index is the fence. Do not
  wait inside the first Ready: retain the reply and its one-use route across
  Advance until later apply pages reach the captured commit. A paginated
  Ready may not release the reply after its first batch.
  Revocation while dispatch is deferred must still prevent a new protected
  request; no legacy dial can bypass that check. Discarded uncommitted configuration
  entries cannot leave a membership fence. Factory restart must install the
  recovered roster into the transport before outbound delivery.
* Receive cancellation may unlink only the file it published, under the same
  snapshot publication lock and after proving no descriptor references it.
  This applies to spool rollback after an unlink failure as well as handler
  error cleanup. Index equality is not file identity. A later local checkpoint at that index
  must survive cancellation and both cold reopens.

## WAL fault model and replay validation

This change guarantees recovery under process crashes and torn final writes,
assuming bytes that completed a durable sync remain intact. The pinned etcd
WAL CRC covers record data but not the outer record type. A valid legacy
leave-joint entry with nil data and a valid HardState can have identical data,
CRC and frame length; changing only the outer type can make one history look
like the other. Therefore legacy WAL bytes alone cannot prove detection of
every arbitrary type-bit corruption while retaining all valid legacy WALs.
Do not describe the checks below as a general media-corruption or rollback
guarantee. Under the crash-only assumption, accept a canonical legacy WAL
whose decoded history satisfies the recovery invariants. If available
evidence contradicts that history or fails to establish committed coverage,
preserve the files and refuse admission; do not infer the higher or lower
commit by convention. The hypothetical origin under a type flip does not by
itself make an otherwise valid observed history inadmissible.

Before opening a writable WAL, repairing a tail or choosing a received
snapshot, replay the exact proposed snapshot or pending-owned cut and its
pinned physical WAL generation read-only under the stable root lock. This
includes a candidate or rollback sibling when that is the generation being
selected. Validate the pinned writer's canonical outer envelope and reject
HardState records carrying the entry-only field 4 before consuming their
commit. Resolve physical entry overwrites using native semantics, retain
identical terminal reappends, and reject a conflicting identity at the same
index and term. Require nondecreasing effective entry terms from the selected
snapshot through the entire suffix, including uncommitted entries. After the
final overwrite, require `S <= C` and one effective entry at every index
`S+1..C`, where `S` is the selected cut and `C` the final durable commit.
Preserve the identity of previously committed slots; a rewrite may discard
only an uncommitted suffix. Compare the validated HardState and effective
suffix with the eventual native replay result under the same pin. Neither a
payload checksum nor an FSM applied marker substitutes for this check. All
validation precedes writer open, repair, exchange, restore or publication of
a replay target.

Validate rollback-stage ownership against only files its builder can create
before recursive cleanup. With `stage` absent and `stage.building` hard-linked
to the matching pending record, an empty `stage.tmp` left by a crash inside
native creation must be resumable. A `.wal.broken` file the builder cannot
produce must instead cause refusal while preserving the stage and foreign
file across two opens. A final-sector tear is repairable only after validating
the complete prefix and exact descriptor/payload and excluding credible
evidence of a later record. An aligned empty HardState embedded in entry data
is not credible evidence because the pinned writer skips empty states. The
genuine-tear fixture must recover its checkpoint on both cold opens.

Detecting changes to type, length and padding in future WAL writes requires
integrity evidence binding those bytes at the WAL codec boundary. Detecting
loss of an entire synced tail additionally requires an independent durable
end witness. Both need a crash-safe generation switch and explicit legacy
policy.
That format change is outside this PR. Any future design must preserve
WAL sync -> FSM apply -> ACK and measure the unchanged primary/hot gate.

## Bounded inspection and cleanup

The WAL image reader must process monotonic entries in amortized O(1) per
entry. Maintain an ordered index sequence and truncate only the replaced
suffix on an actual overwrite. Do not iterate every retained map entry for
each append. Preserve the exact physical framing digest and overwrite
semantics, including entries through 12 followed by replacement of 7-9 when
testing a snapshot at 10. Set a 64 MiB heap budget for inspected payloads.
At 100k entries of 64 KiB, both reusable and divergent, owner work attributable
to inspection must pause processing for at most 10 ms per turn at p99,
excluding unrelated disk-sync time. Scan on a worker against a pinned WAL
generation; the owner accepts a result only when WAL identity, segment
generation, last physical record and native cut still match under its lock.
A mismatch discards the result and reschedules without blocking Ready. After
a bounded retry budget, refuse the snapshot rather than skip verification.
For larger images, decode and hash physical WAL records incrementally, spool
candidate reconstruction bytes to a same-root private synced file, and hold
only bounded index/offset metadata in memory. Stream the verified final
prefix to the sibling WAL; never interpret a newer physical record as proof
that an earlier physical entry above S did not exist. The spool is local
scratch, not a selected WAL or recovery authority, and is removed only after
the durable cut or fail-closed cleanup. Measure reusable and divergent
10k/50k/100k-entry WALs and fixed-count varying payload bytes, including
owner callback stall and heap high-water mark. More than 64 MiB heap or 10 ms
p99 owner pause is a failed performance gate, not a reason to skip verification.
The pinned public etcd decoder allocates a complete frame. Preflight its
length against a conservative working-memory budget before decoding; an
oversized record is an explicit resource refusal before Step, not an
unbounded allocation or a partially accepted snapshot. Do not claim that
every legacy oversized frame remains installable under the fixed heap bound.
The same bound applies to sibling reconstruction and displaced-WAL retirement.

## Asynchronous response barrier

Tag original outbound messages in each Ready with the committed index whose
acknowledgement they represent. This covers entry-bearing Append, standalone
heartbeat and empty Append responses alike. Any response advertising commit
ahead of applied is retained in bounded owner storage until
Save, explicit Sync, and FSM apply through that index succeed. Storage worker
completions continue to drain independently; holding a peer response must not
block the task that completes its fence. On failed/ambiguous persistence,
send no dependent reply and retain admission closed. Messages unrelated to
the new committed prefix may follow their existing lane. On success, release
the exact saved type, term, context and destination once, after apply, on the
appropriate priority lane. A deferred route cannot count toward lease or
session authority after revocation. Tests block each fence and inspect every
dispatch lane, readiness channel, and full message equality.
Coalesce or safely withhold repeated heartbeat replies while apply is held;
exhausting the outbound-control budget must not kill the node or release an
unapplied acknowledgement. The protected async ingress must either drain its
receipt-bearing queues with the same current-session Step check or explicitly
refuse enqueue; it cannot acknowledge a request that no owner selects.
Readiness reports `Restoring` for the entire live async snapshot transition,
including the time spent in FSM Restore and the failure arm.
Release deferred replies independently per dispatch lane: a full lane cannot
head-of-line block a writable lane and retain its permits. Backpressure is
applied before native Step when the bounded queue cannot retain another
non-droppable response. A safely retryable Raft control response may be
withheld or dropped without fabricating an acknowledgement; budget exhaustion
must not terminate a healthy node.

After a replacement has a durable completed cut and no pending, descriptor,
reader or backup reference to the displaced WAL, reclaim its `.retained`
directory under the stable root lock with directory sync. Ambiguity retains
evidence; cleanup failure is reported but does not authorize replay from the
old history. Avoid repeated full descriptor/body verification under a long
publication lock; reuse an immutable verified inventory only within the same
locked operation, and revalidate identity when crossing the lock boundary.

## Verification and rollout

Use failure-first regressions for each invariant. Include inline and file-token
two-crash tests, actual Pebble stream/SST restore kills, commit-only Save and
Sync failures, asynchronous readiness while Sync is blocked, real transport
callback rebind, symlinked backup refusal, and full native response equality.
Run focused normal and race tests, full lint, Lean warning-as-error and axiom
report. Five independent review lenses must inspect the final implementation.
After signed commit and normal push, require CI and a review of the exact final
HEAD, then run the original 10-pair primary/hot gate on disposable lab hosts.
If any safety or performance gate fails, keep the PR draft and do not merge.
