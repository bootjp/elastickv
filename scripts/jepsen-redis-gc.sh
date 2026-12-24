#!/usr/bin/env bash
# Run from the repository root on an isolated runner with Java and Leiningen.
set -euo pipefail
umask 077
topology=${1:?usage: jepsen-redis-gc.sh single|multi}
case "$topology" in single|multi) ;; *) exit 2 ;; esac
work=$(mktemp -d)
logs=${REDIS_GC_LOG_DIR:-$work/logs}
mkdir -p "$logs"
logs=$(cd "$logs" && pwd -P)
pids=()
cleanup() {
  local code=$?
  if (("${#pids[@]}")); then
    kill "${pids[@]}" 2>/dev/null || true
    wait "${pids[@]}" 2>/dev/null || true
  fi
  if ((code != 0)); then
    tail -60 "$logs"/n?.log 2>/dev/null || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

python3 scripts/jepsen-redis-gc-overlay.py "$PWD" "$work/overlay"
go build -overlay "$work/overlay/overlay.json" -o "$work/server" .
for bin in raftadmin elastickv-split elastickv-list-routes; do
  go build -o "$work/$bin" "./cmd/$bin"
done
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
  -addext subjectAltName=IP:127.0.0.1 -keyout "$work/key.pem" -out "$work/cert.pem" 2>/dev/null
openssl rand -hex 32 > "$work/token"
export RAFTADMIN_TLS=true RAFTADMIN_TLS_CA_CERT="$work/cert.pem"

bootstrap='n1=127.0.0.1:27101,n2=127.0.0.1:27102,n3=127.0.0.1:27103'
peers='1=n1@127.0.0.1:27101,n2@127.0.0.1:27102,n3@127.0.0.1:27103;2=n1@127.0.0.1:27201,n2@127.0.0.1:27202,n3@127.0.0.1:27203'
frontends='127.0.0.1:27101=127.0.0.1:27301,127.0.0.1:27102=127.0.0.1:27302,127.0.0.1:27103=127.0.0.1:27303'
multi_env=false
if [[ "$topology" == multi ]]; then
  multi_env=true
  export ELASTICKV_ENABLE_MIGRATION_IMPORT_OPCODE=true ELASTICKV_ENABLE_MIGRATION_PROMOTE_OPCODE=true
  export ELASTICKV_ENABLE_MIGRATION_CLEANUP_OPCODE=true
  frontends+=',127.0.0.1:27201=127.0.0.1:27301,127.0.0.1:27202=127.0.0.1:27302,127.0.0.1:27203=127.0.0.1:27303'
fi
for n in 1 2 3; do
  if [[ "$topology" == multi ]]; then
    topology_args=(--raftGroups "1=127.0.0.1:2710$n,2=127.0.0.1:2720$n"
                   --raftGroupPeers "$peers" --shardRanges ':=1'
                   --splitMigrationTokenFile "$work/token" --splitMigrationPeerAuthEnforced --readWatermarkAdvance)
  else
    topology_args=(--raftBootstrapMembers "$bootstrap")
  fi
  ELASTICKV_SINGLE_GROUP_REDIS_FENCE_GC=true ELASTICKV_MULTI_GROUP_REDIS_FENCE_GC="$multi_env" \
    "$work/server" --raftId "n$n" --raftDataDir "$work/data$n" \
    --address "127.0.0.1:2710$n" --redisAddress "127.0.0.1:2730$n" --raftRedisMap "$frontends" \
    --metricsAddress '' --pprofAddress '' --dynamoAddress '' \
    --grpcTLSCAFile "$work/cert.pem" --grpcTLSCertFile "$work/cert.pem" --grpcTLSKeyFile "$work/key.pem" \
    "${topology_args[@]}" > "$logs/n$n.log" 2>&1 &
  pids+=("$!")
done

leader=
for ((i=0; i<60; i++)); do
  for n in 1 2 3; do
    address="127.0.0.1:2710$n"
    if [[ $("$work/raftadmin" "$address" state 2>/dev/null) == 'state: LEADER' ]]; then
      leader=$address
      break
    fi
  done
  [[ -z "$leader" ]] || break
  sleep 1
done
test -n "$leader"
raft_addresses='127.0.0.1:27101,127.0.0.1:27102,127.0.0.1:27103'
if [[ "$topology" == multi ]]; then
  # Transfer leadership of the group that receives z- after cutover.
  raft_addresses='127.0.0.1:27201,127.0.0.1:27202,127.0.0.1:27203'
  for ((i=0; i<30; i++)); do
    if grep -q 'Jepsen Redis fence GC activated group_id=2' "$logs"/n?.log; then break; fi
    sleep 1
  done
  grep -q 'Jepsen Redis fence GC activated group_id=2' "$logs"/n?.log
  catalog=$("$work/elastickv-list-routes" --address "$leader" --tls-ca-file "$work/cert.pem")
  split=("$work/elastickv-split" --address "$leader" --tls-ca-file "$work/cert.pem" --token-file "$work/token")
  # Create the destination's fence through Redis while group 1 still owns z-.
  redis_port=$(printf '%s' "$frontends" | tr ',' '\n' | awk -F= -v leader="$leader" '$1 == leader {split($2, addr, ":"); print addr[2]}')
  python3 - "$redis_port" <<'PY'
import socket
import sys

with socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=5) as conn:
    with conn.makefile("rb") as replies:
        conn.sendall(b"MULTI\r\nRPUSH z-gc-canary 1\r\nRPUSH z-gc-canary 2\r\nEXEC\r\n")
        expected = [b"+OK\r\n", b"+QUEUED\r\n", b"+QUEUED\r\n", b"*2\r\n", b":1\r\n", b":2\r\n"]
        for want in expected:
            reply = replies.readline()
            if reply != want:
                raise SystemExit(f"Redis migration canary: expected {want!r}, got {reply!r}")
PY
  submission=$("${split[@]}" --route-id "$(jq -er '.routes[0].route_id' <<< "$catalog")" \
    --expected-version "$(jq -er .catalog_version <<< "$catalog")" --split-key m --target-group-id 2)
  job=$(awk '/^job_id:/ {print $2}' <<< "$submission")
  test -n "$job"
  phase=
  for ((i=0; i<180; i++)); do
    "${split[@]}" --get-job-id "$job" --job-json > "$logs/split-job.json"
    phase=$(jq -er .phase "$logs/split-job.json")
    [[ "$phase" != SPLIT_JOB_PHASE_FAILED ]] || break
    [[ "$phase" != SPLIT_JOB_PHASE_DONE ]] || break
    sleep 1
  done
  test "$phase" = SPLIT_JOB_PHASE_DONE
fi

(
  cd "${REDIS_GC_JEPSEN_DIR:-jepsen}"
  "${LEIN:-lein}" run -m elastickv.redis-gc-workload --local --host 127.0.0.1 \
    --topology "$topology" --ports 27301,27302,27303 \
    --raftadmin-bin "$work/raftadmin" --raft-addresses "$raft_addresses" \
    --time-limit 40 --rate 20 --concurrency 6 --key-count 24 --max-writes-per-key 128
)

# HLC timestamps can lead wall time across a leadership transfer. Keep the
# nodes alive for the retention window and subsequent bounded GC passes.
reclamation_deadline=$((SECONDS + 60))
require_reclamation() {
  local group=$1 key_pattern=$2
  while ! grep -Eq "Jepsen Redis fence physically reclaimed.*group_id=$group key=$key_pattern" "$logs"/n?.log; do
    if ((SECONDS >= reclamation_deadline)); then
      echo "Missing physical Redis fence reclamation in group $group for $key_pattern ($topology)" >&2
      return 1
    fi
    sleep 1
  done
}
require_reclamation 1 'a-'
if [[ "$topology" == multi ]]; then
  require_reclamation 2 'z-[0-9]+$'
  require_reclamation 2 'z-gc-canary$'
else
  require_reclamation 1 'z-'
fi
