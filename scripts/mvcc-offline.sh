#!/usr/bin/env bash
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
pin=a53eb217c39d1d195c0e3e033fd7a890f2a3336b
case ${1:-help} in
  help)
    echo "Archived v1 recovery revision $pin"
    echo "bash scripts/mvcc-offline.sh build /absolute/path/to/old-server"
    echo "bash scripts/mvcc-offline.sh test"
    echo "Follow docs/mvcc-v2-only.md on an isolated, stopped copy."
    exit 0 ;;
  build) [[ ${2:-} == /* && ! -e $2 ]] || { echo 'Provide a new absolute output path' >&2; exit 2; } ;;
  test) ;;
  *) exit 2 ;;
esac
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git archive "$pin" | tar -x -C "$tmp"
cd "$tmp"
if [[ $1 == build ]]; then
  go build -o "$2" .
else
  go test -count=1 ./store ./internal/raftengine/etcd ./internal/server \
    -run '^Test(MVCCStartupRecoversAfterCrashBeforePeerPublication|MVCCSplitStartupRestartsAfterLocalGC|MVCCSplitStartupRecoversPendingPublication|DispatchMVCCMigrationPreparesOfflineNativeGroup|MemComparableMigrationCopiesAllVersionsInNewOrder|MVCCStartupReplaysAcrossActivationBeforeExchange|MVCCEncryptedActivationProvisionsAndMigrates|MVCCStartupSignsFinalEncryptedReplayCut|ProtectedMVCCLearnerCompletesThroughRuntimeTLS)$'
fi
