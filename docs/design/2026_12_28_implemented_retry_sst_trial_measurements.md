# Retry incomplete SST measurements during transaction GC tests

Status: Implemented
Author: bootjp
Date: 2026-12-28

## Problem on the base revision

After compaction Pebble can unlink an obsolete SST between directory listing
and file inspection. This happened in [a transaction GC trial](https://github.com/bootjp/elastickv/actions/runs/52192712984/job/161395968891).
The polling callback reports the walk error to the parent test, ending the
attempt outside the retry mechanism.

## Scope

- Treat a failed directory walk as an incomplete sample. Report its error
  through the current polling attempt and discard the sample.
- Record the reopened measurement only when a full walk succeeds and SST
  bytes equal Pebble's live table bytes. Keep the five-second deadline,
  25 ms interval, compactions, byte accounting and GC assertions intact.
- Keep one-shot measurements strict. No production GC or storage changes.

## Verification

A missing SST on the first reopened walk of each trial was retried and
the test passed. Persistent failures still failed at the five-second
deadline. Ten compaction and reopen runs passed under the race detector,
as did all six related store tests.
