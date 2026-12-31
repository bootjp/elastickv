#!/usr/bin/env bash
# Use the same pinned writer for the release server and its integration tests.
# Run from the module root. Keep generated files out of the source tree.
set -euo pipefail
case "${1:-}" in
  build|test) action=$1; shift ;;
  *) echo 'usage: bash scripts/walobserver/go.sh build|test [go flags and packages]' >&2; exit 2 ;;
esac
export GOWORK=off
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
go mod download go.etcd.io/etcd/server/v3 go.etcd.io/etcd/pkg/v3
python3 scripts/walobserver/build.py "$work/observer" >/dev/null
go "$action" -mod=readonly -modfile="$work/observer/observer.mod" \
  -overlay="$work/observer/overlay.json" "$@"
