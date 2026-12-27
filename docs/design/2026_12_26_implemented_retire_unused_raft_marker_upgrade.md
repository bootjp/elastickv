# Retire the unused unprotected Raft marker upgrade

Status: Implemented
Author: bootjp
Date: 2026-12-26

## Scope

The M1b work in f6c73ace4 added an internal function to replace an
existing unprotected etcd marker with a fenced marker. Only its own tests
called `noderuntime.UpgradeRaftEngineMarkerFence`. No server, operator command
or tagged build used it.

The supported paths have separate responsibilities. Fresh unprotected
groups call `PrepareFreshRaftEngineMarkerFence` before opening the FSM.
Startup preserves existing markers. The offline `bootstrap upgrade-marker`
command uses `raftbootstrap.Store.UpgradeRequiredMarkerFence` under
exclusive ownership for protected groups with a matching identity.
These paths and both marker formats remain unchanged.

## Changes

Remove the unused replacement function and its dedicated tests. Keep
coverage of permissions, exact marker bytes and repeat startup using the
actual fresh directory and preflight paths. Backdate the marker before
reopening it and check its identity, permissions and modification time
to catch same-file rewrites and permission changes. Check compatibility with
`raftbootstrap.MarkerLegacyFenced` so an accidental change to the local
reader and writer cannot silently change the format.

Exercise the offline command with otherwise valid identity, intent and
WAL fixtures. Check that missing, unprotected and malformed markers are
rejected without changing the marker in either dry-run or apply mode.
Leave the existing protected V1 to V2 upgrade and ownership tests in place.

## Verification

Search references across build tags and compare executable reachability.
Run the node runtime, bootstrap marker and offline command tests under
the race detector. Check that a temporary incompatible fence value breaks
the new compatibility assertion. Run lint and check the diff.
