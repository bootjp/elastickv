# Cancel the peer metadata pipe without writing

Status: Proposed
Author: bootjp
Date: 2026-12-29

## Problem

The FIFO fixture in the [asynchronous storage tests](2026_10_30_partial_raft_async_storage_writes.md)
closes one channel for both successful publication and cancellation.
Before the writer opens, closing the channel cancels the open. After
it opens, the same signal copies the saved peer metadata. If a reader
has already disconnected, the early-failure test can report a broken
pipe instead of cancellation.

The failure occurred in three of eighty paired runs. In a separate
instrumented run the writer opened in three of 120 early failures.
The engine's peer metadata reader did not run in those three cases.
The identity of any other reader is unknown.

## Scope

- Keep the real FIFO, nonblocking writer open and the original Raft
  configuration failure. Keep the timeout, rescue reader and join checks.
- Send the saved bytes only when the normal test is ready for the peer
  metadata read to proceed. Closing the channel without sending cancels
  the writer before or after it opens. Report write and close failures.
- Remove the unused read of the previous peer metadata in the failure
  case. Leave production code and the normal heartbeat checks untouched.

## Validation

Use a real reader to open the FIFO, wait for the writer to connect, then
disconnect before cancellation. Check that the old fixture tries to write
and that the revised fixture joins with cancellation. Verify an actual
write failure still reaches the caller. Run both engine cases repeatedly
with race detection, then run the package race tests and lint.
