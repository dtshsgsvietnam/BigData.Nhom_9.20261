#!/usr/bin/env bash
# Run in Git Bash. Use one replay driver at a time in the smoke namespace.
set -euo pipefail
export MSYS2_ARG_CONV_EXCL='*'
cd "$(dirname "${BASH_SOURCE[0]}")/.."

usage() {
  echo "Usage: bash scripts/demo-replay.sh {prepare|run} [smoke-session.sh]" >&2
  exit 2
}

fail() { printf 'Demo: %s\n' "$*" >&2; exit 1; }

[[ $# -ge 1 && $# -le 2 && ( $1 == prepare || $1 == run ) ]] || usage
action=$1
session=${2:-data/platform-lab/evidence-smoke-1209-220159/session.sh}
[[ -f "$session" ]] || fail "Missing smoke session: $session"
source "$session"
[[ $MODE == smoke && $NS == wao-smoke-* ]] || fail "Use a prepared smoke namespace, separate from pilot and history."
[[ "$(kubectl config current-context)" == kind-wao-platform ]] || fail "Select the kind-wao-platform context."

evidence="$LOCAL_EVID/classroom-replay"
ready="$evidence/prepared-run.txt"
kafka_jar=/workspace/ivy/jars/org.apache.spark_spark-sql-kafka-0-10_2.12-3.5.7.jar

cached_jars() {
  runner sh -ec '
    test -s "$1"
    test -s /workspace/ivy/jars/org.apache.spark_spark-token-provider-kafka-0-10_2.12-3.5.7.jar
    test -s /workspace/ivy/jars/org.apache.kafka_kafka-clients-3.4.1.jar
    printf "%s\n" /workspace/ivy/jars/*.jar | paste -sd, -
  ' _ "$kafka_jar"
}

if [[ $action == prepare ]]; then
  mkdir -p "$evidence"
  : > "$ready"
  for service in minio kafka spark-master spark-worker wao-runner clickhouse; do
    k rollout status "deployment/$service" --timeout=60s
  done
  [[ $(k get deployment/spark-worker -o 'jsonpath={.status.readyReplicas}') == 2 ]] \
    || fail "The smoke namespace must have two ready Spark workers."
  runner test -r "$HMAN" || fail "Run the smoke History first (Windows guide, section 2.5B)."

  if ! cached_jars >/dev/null 2>&1; then
    printf 'Copying the Kafka connector cache from the verified smoke run.\n'
    kubectl -n wao-smoke-1208-105640 exec deployment/wao-runner \
      -- tar -C /workspace/ivy -cf - jars |
      k exec -i deployment/wao-runner -- sh -ec 'mkdir -p /workspace/ivy; tar -C /workspace/ivy -xf -'
  fi
  cached_jars >/dev/null

  run="class-smoke-$(date -u +%Y%m%d-%H%M%S)-$$"
  cfg grant --scope "kube-$run" --run "$run" --spark-role replay
  refresh_spark
  k exec deployment/kafka -- /bin/sh /platform/kafka_replay_topic.sh "wao-replay-$run"
  printf '%s\n' "$run" > "$ready"
  printf '\nReady: %s\nSnapshot: %s\nHistory: %s\n' "$run" "$SNAP" "$HIST"
  printf 'Live command: bash scripts/demo-replay.sh run %q\n' "$session"
  exit
fi

if [[ ! -s "$ready" ]] || ! read -r run < "$ready" || [[ $run != class-smoke-* ]]; then
  fail "Run 'bash scripts/demo-replay.sh prepare' first. Each live run uses a fresh topic and checkpoint."
fi
jars=$(cached_jars)
runner test -r "$HMAN"
output="$evidence/$run"
mkdir "$output"
: > "$ready"

printf 'Replay %s | snapshot %s | 2 Spark workers | inject failure at batch 1\n' "$run" "$SNAP"
started=$SECONDS
if ! k exec -i deployment/wao-runner \
  -- env WAO_SPARK_CORES=2 WAO_MAX_OFFSETS=5 WAO_TRIGGER='5 seconds' WAO_LAG_INTERVAL=2 \
  WAO_SPARK_KAFKA_JARS="$jars" bash -s -- "$SNAP" "$run" 300 "$HMAN" 1 \
  < infra/platform/kubernetes/replay.sh 2>&1 |
  tee "$output/terminal.log" |
  grep --line-buffered -E '^WAO_(QUERY_START|PRODUCER_DONE|INJECT_FAILURE|FINALIZED) |^Draining run '; then
  tail -n 24 "$output/terminal.log" >&2
  fail "Replay failed. See $output/terminal.log. Run prepare before a fresh attempt."
fi

remote="/workspace/replay/$run"
for file in producer.json stream.log drain.log hourly-compare.json topn.json summary.json; do
  runner cat "$remote/$file" > "$output/$file"
done

"$HOST_PY" -X utf8 - "$output" <<'PY'
import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
comparison = json.loads((root / "hourly-compare.json").read_bytes())
summary = json.loads((root / "summary.json").read_bytes())
recovery = summary["recovery"]
rate = summary["rate"]
if (
    comparison["status"] != "MATCH"
    or comparison["history"]["views"] != 13
    or comparison["replay"]["views"] != 13
    or summary["source_events"] != 12
    or summary["missing_expected_windows"] != 0
    or summary["duplicate_output_keys"] != 0
    or rate["acked"] != 12
    or not rate["drained_observed"]
    or not recovery
    or recovery["fault_batch"] != 1
    or recovery["first_observed_committed_batch"] != 1
):
    sys.exit("Replay finished but did not satisfy the classroom smoke checks.")
print("\nMATCH | Kafka ACK 12 | History 13 views | Replay 13 views | Kafka lag 0")
print(f"Recovered batch {recovery['fault_batch']} with checkpoint query {recovery['checkpoint_query_id']}")
print(f"Fault to first observed commit: {recovery['seconds_to_first_observed_commit']:.2f} s")
print("Missing windows: 0 | Duplicate keys: 0")
PY
printf 'Elapsed from replay launch: %d s | Evidence: %s\n' "$((SECONDS - started))" "$output"
