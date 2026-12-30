# Encode Redis collection key lengths consistently

Status: Proposed
Author: bootjp
Date: 2026-12-28

## Persisted key layout

Hash, list, set, stream and sorted set keys share one component after
their family prefix. Append a four-byte big-endian length followed by the
raw user key with one private store helper. Keep prefix selection, buffer
capacity, version, member, score, index and other suffixes in each builder.
This preserves lexicographic ordering and scan bounds.

The existing builders return byte slices and have no error channel.
Preserve their low 32 bits of length encoding for compatibility. Make
that narrowing explicit in one place. Do not allocate a second key buffer
or introduce new protocol limits. Input admission is outside this change.

## Verification

Compare every builder with the existing format using independent byte
fixtures, empty and binary keys. Test length boundaries without allocating
multi-gigabyte slices. Check scan prefixes, run codec and Redis tests
under the race detector, benchmark key construction and run the scheduled
Jepsen stress suite.
