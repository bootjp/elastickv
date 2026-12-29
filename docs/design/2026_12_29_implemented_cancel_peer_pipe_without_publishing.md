# Cancel the peer metadata pipe without writing

Status: Implemented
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

## Result

The normal path now sends the saved bytes after checking heartbeat
progress. Closing the channel without a send cancels before or after
the writer opens. A close error takes precedence over cancellation. The
early failure fixture no longer reads the peer file before removing it.

The new reader-disconnect regression failed four times with a broken
pipe before the change. After the change the two real engine cases and
the regression each passed 100 times under the race detector. Separate
temporary overlays confirmed that sending to a disconnected reader
still reports EPIPE and that a close failure still reports EIO.

The etcd engine race suite passed 943 top-level tests with 16 skips.
Package lint reported no issues.

## Additional regression coverage

The initial runs above covered the original three cases. The extended
fixture also publishes to a disconnected reader and requires EPIPE.
With the reader still connected, cancellation must return no bytes
and publication must deliver the supplied bytes. Both paths must
leave the reader at EOF when the writer reports completion.

The byte-delivery and broken-write cases use anonymous pipes for
exclusive control of each reader. They check descriptor closure
before reading to EOF and exercise the same post-open function as
the FIFO. A writer with a distinct close error checks that both paths
close exactly once and report the failure. The engine cases retain
the named FIFO and the real peer-file reader. All writer cases check
the result received over the completion channel. After sending the
metadata, the engine fixture requires successful completion.
If a failed write is followed by a close failure, the completion
must retain the original write error and close the writer once. Use
a distinct injected cause so a fixed broken-pipe error cannot pass.
