#!/usr/bin/env bash
set -euo pipefail
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export PATH="$work:$PATH"
cat > "$work/raftadmin" <<'ADMIN'
#!/usr/bin/env bash
set -eu
node=${1: -1}
[[ $2 == status ]]
if [[ ${NONMONOTONIC:-} == yes && $node == 1 ]]; then
  echo "commit_index: 60"
else
  echo "commit_index: $((50 + node))"
fi
snapshot=${SNAPSHOT:-75}
if [[ ${STALE_NODE:-} == "$node" ]]; then snapshot=53; fi
echo "last_snapshot_index: $snapshot"
if [[ ${FAULT:-} == status && $node == 2 ]]; then exit 7; fi
ADMIN
cat > "$work/curl" <<'HTTP'
#!/usr/bin/env bash
set -eu
while [[ $1 != --data ]]; do shift; done
request=$2
node=${3: -2:1}
jq -e '.TableName == "jepsen_append" and .ConsistentRead and .Limit == 100' <<< "$request" >/dev/null
case ${FAULT:-} in
  unavailable) [[ $node != ${FAULT_NODE:-3} ]] || exit 22 ;;
  invalid) echo '{"Items":null}'; exit ;;
  empty) echo '{"Items":[]}'; exit ;;
  cursor) echo '{"Items":[],"LastEvaluatedKey":{}}'; exit ;;
esac
if [[ ${FAULT:-} == stalled ]] || ! jq -e '.ExclusiveStartKey' <<< "$request" >/dev/null; then
  echo '{"Items":[{"pk":{"S":"1"},"val":{"L":[{"N":"1"}]}}],"LastEvaluatedKey":{"pk":{"S":"1"}}}'
else
  jq -e '.ExclusiveStartKey == {"pk":{"S":"1"}}' <<< "$request" >/dev/null
  token=2
  if [[ ${FAULT:-} == mismatch && $node == ${FAULT_NODE:-2} ]]; then token=3; fi
  jq -nc --arg token "$token" '{Items:[{pk:{S:"2"},val:{L:[{N:$token}]}}]}'
fi
if [[ ${FAULT:-} == late && $node == 2 ]]; then exit 22; fi
HTTP
chmod +x "$work/raftadmin" "$work/curl"
script=$(dirname "$0")/ci-dynamodb-seal-restart-check.sh
check() {
  bash "$script" "$1" "$mode" "$directory" "$work/raftadmin"
}
reject() {
  if check "$1" > "$work/failure.log" 2>&1; then
    echo "unexpected success: $1 mode=$mode fault=${FAULT:-none} node=${FAULT_NODE:-default}" >&2
    exit 1
  fi
}
for mode in off on; do
  directory="$work/$mode"
  mkdir -p "$directory"
  if [[ $mode == on ]]; then
    for node in 1 2 3; do
      mkdir "$directory/n$node"
      echo '{"raft_applied_index":12}' > "$directory/n$node/keys.json"
    done
  fi
  reject capture
  FAULT=status reject start
  reject capture
  : > "$directory/dynamodb-seal-start-indexes.txt"
  reject capture
  printf '51\n52\n' > "$directory/dynamodb-seal-start-indexes.txt"
  reject capture
  check start
  FAULT=status reject capture
  SNAPSHOT=53 reject capture
  for stale_node in 1 2 3; do
    STALE_NODE="$stale_node" reject capture
  done
  NONMONOTONIC=yes check start
  SNAPSHOT=55 reject capture
  SNAPSHOT=60 reject capture
  SNAPSHOT=61 check capture
  check start
  for fault in unavailable late invalid empty stalled cursor mismatch; do
    FAULT="$fault" reject capture
  done
  check capture
  [[ $(wc -l < "$directory/dynamodb-seal-before.jsonl") -eq 2 ]]
  for node in 1 2 3; do
    cmp "$directory/dynamodb-seal-before.jsonl" "$directory/dynamodb-seal-before-n$node.jsonl"
  done
  for fault_node in 1 2 3; do
    FAULT_NODE="$fault_node" FAULT=mismatch reject verify
    FAULT_NODE="$fault_node" FAULT=unavailable reject verify
  done
  FAULT=late reject verify
  check verify
  for node in 1 2 3; do
    cmp "$directory/dynamodb-seal-before.jsonl" "$directory/dynamodb-seal-after-n$node.jsonl"
  done
  if [[ $mode == on ]]; then
    echo '{"raft_applied_index":75}' > "$directory/n2/keys.json"
    reject capture
    mv "$directory/n2/keys.json" "$directory/n2/unavailable"
    reject capture
  fi
done
echo "Seal restart evidence tests passed"
