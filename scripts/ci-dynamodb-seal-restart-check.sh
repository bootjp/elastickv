#!/usr/bin/env bash
set -euo pipefail

phase=${1:?usage: ci-dynamodb-seal-restart-check.sh start|capture|verify}
mode=${2:-off}
directory=${3:-/tmp/elastickv-ci}
admin=${4:-/tmp/elastickv-raftadmin-bin}
prefix="$directory/dynamodb-seal"
before="$prefix-before.jsonl"
commits="$prefix-start-indexes.txt"
snapshots="$prefix-snapshot-indexes.txt"

if [[ $mode != on && $mode != off ]]; then
  echo "invalid encryption mode" >&2
  exit 2
fi

# All three CI members are in one group. Bound indexes to positive decimal
# values in the local fixture before using Bash integer arithmetic.
read_index() {
  local status index
  # capture calls read_index in a command substitution where errexit may be off.
  status=$("$admin" "127.0.0.1:5005${1}" status) || return 1
  index=$(awk -v key="$2:" '$1 == key { print $2 }' <<< "$status") || return 1
  if [[ ! $index =~ ^[1-9][0-9]{0,17}$ ]]; then
    echo "missing or invalid $2 for node $1" >&2
    return 1
  fi
  printf '%s\n' "$index"
}

read_items() {
  local node=$1 response request cursor=null next page
  for page in {1..1000}; do
    request=$(jq -nc --argjson cursor "$cursor" \
      '{TableName:"jepsen_append",ConsistentRead:true,Limit:100} +
       (if $cursor == null then {} else {ExclusiveStartKey:$cursor} end)')
    response=$(curl -fsS --retry 10 --retry-all-errors --retry-delay 1 --max-time 10 \
      -H 'X-Amz-Target: DynamoDB_20120810.Scan' \
      -H 'Content-Type: application/x-amz-json-1.0' \
      --data "$request" \
      "http://127.0.0.1:6380${node}/")
    jq -es 'length == 1 and (.[0] |
      (.Items | type == "array") and
      (.LastEvaluatedKey == null or
        (.LastEvaluatedKey | (keys == ["pk"]) and (.pk | keys == ["S"]) and
          (.pk.S | type == "string" and test("^[0-9]+$")))))' \
      <<< "$response" >/dev/null
    jq -cS '.Items[]' <<< "$response"
    next=$(jq -cS '.LastEvaluatedKey // null' <<< "$response")
    if [[ $next == null ]]; then
      break
    fi
    if [[ $next == "$cursor" ]]; then
      echo "DynamoDB Scan cursor did not advance on node $node" >&2
      return 1
    fi
    cursor=$next
    if (( page == 1000 )); then
      echo "DynamoDB Scan exceeded 1000 pages on node $node" >&2
      return 1
    fi
  done | LC_ALL=C sort
}

scan_members() {
  local stage=$1 node file
  for node in 1 2 3; do
    file="$prefix-$stage-n$node.jsonl"
    read_items "$node" > "$file"
    if [[ $stage == before && $node == 1 ]]; then
      jq -es 'any(.[]; has("val"))' "$file" >/dev/null
      cp "$file" "$before"
    elif ! cmp -s "$before" "$file"; then
      echo "DynamoDB seal scan mismatch $stage restart through node $node" >&2
      return 1
    fi
  done
}

case $phase in
  start)
    for node in 1 2 3; do
      read_index "$node" commit_index
    done > "$commits"
    ;;
  capture)
    # Keep the text indexes in endpoint order. A partial start is invalid.
    initial=0
    count=0
    while IFS= read -r index; do
      [[ $index =~ ^[1-9][0-9]{0,17}$ ]] || exit 1
      if (( index > initial )); then initial=$index; fi
      count=$((count + 1))
    done < "$commits"
    [[ $count == 3 ]] || exit 1
    : > "$snapshots"
    for node in 1 2 3; do
      snapshot=$(read_index "$node" last_snapshot_index)
      sidecar="$directory/n${node}/keys.json"
      floor=0
      if [[ $mode == on && ! -f $sidecar ]]; then
        echo "node $node is missing its encrypted sidecar" >&2
        exit 1
      fi
      if [[ -e $sidecar ]]; then
        floor=$(jq -er '.raft_applied_index' "$sidecar")
      fi
      if [[ ! $floor =~ ^(0|[1-9][0-9]{0,17})$ ]] || \
        (( snapshot <= floor || snapshot <= initial )) || [[ $mode == on && $floor == 0 ]]; then
        echo "node $node snapshot=$snapshot must exceed initial commit=$initial and sidecar=$floor" >&2
        exit 1
      fi
      echo "node $node snapshot index: $snapshot; sidecar index: $floor; initial commit: $initial" | tee -a "$snapshots"
    done
    scan_members before
    ;;
  verify)
    scan_members after
    echo "DynamoDB seal scans agree across restart through all three endpoints"
    ;;
  *) echo "invalid phase: $phase" >&2; exit 2 ;;
esac
