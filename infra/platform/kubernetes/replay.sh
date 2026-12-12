#!/bin/bash
# Run inside wao-runner after provisioning the replay scope and creating its empty Kafka topic.
set -euo pipefail

snapshot=${1:?snapshot ID}
run=${2:?run ID}
factor=${3:?speed factor}
history=${4:?absolute path to batch aggregate manifest}
fault=${5:-}
[[ $snapshot =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ && $run =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ ]]
topic="wao-replay-$run"
out="/workspace/replay/$run"
test -r "$history"
mkdir -p /workspace/replay
mkdir "$out"

spark=/opt/spark/bin/spark-submit
driver=(--master spark://spark-master:7077 --executor-cores 1 --executor-memory 768m
  --total-executor-cores "${WAO_SPARK_CORES:-2}" --driver-memory 1g
  --conf spark.driver.host=wao-runner --conf spark.driver.bindAddress=0.0.0.0
  --conf spark.driver.port=7078 --conf spark.blockManager.port=7079
  --conf spark.executorEnv.PYTHONPATH=/repo:/opt/wao-stream-deps)
if [[ -n ${WAO_SPARK_KAFKA_JARS:-} ]]; then
  connector=(--jars "$WAO_SPARK_KAFKA_JARS")
else
  connector=(--conf "spark.jars.ivy=/workspace/ivy" --repositories https://repo.maven.apache.org/maven2
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7)
fi
args=(--snapshot-id "$snapshot" --run-id "$run" --topic "$topic")
processor=("$spark" "${driver[@]}" "${connector[@]}" processing/replay_stream.py "${args[@]}"
  --max-offsets "${WAO_MAX_OFFSETS:-50000}" --trigger "${WAO_TRIGGER:-5 seconds}")
stop_job() { if [[ -n ${1:-} ]]; then kill "$1" 2>/dev/null || true; wait "$1" || true; fi; }
monitor_pid= driver_pid=
trap 'stop_job "$driver_pid"; stop_job "$monitor_pid"' EXIT

python3 infra/platform/monitor_replay.py "${args[@]}" --bootstrap kafka:29092 --endpoint http://minio:9000 \
  --interval "${WAO_LAG_INTERVAL:-2}" --out "$out/lag.jsonl" > "$out/monitor.log" 2>&1 &
monitor_pid=$!
first=(--mode stream)
if [[ -n $fault ]]; then first+=(--fail-after-batch "$fault"); fi
"${processor[@]}" "${first[@]}" > "$out/stream.log" 2>&1 &
driver_pid=$!
ready=0
for ((i=0;i<180;i++)); do
  if grep -q '^WAO_QUERY_START ' "$out/stream.log"; then ready=1; break; fi
  if ! kill -0 "$driver_pid" 2>/dev/null; then break; fi
  sleep 1
done
if [[ $ready != 1 ]]; then tail -n 50 "$out/stream.log" >&2; exit 1; fi
grep -m1 '^WAO_QUERY_START ' "$out/stream.log"

(
  set -a
  source /secrets/run/producer.env
  set +a
  python3 -m ingestion.replay_producer "${args[@]}" --bootstrap kafka:29092 --endpoint http://minio:9000 \
    --speed-factor "$factor" --receipt "$out/producer.json"
) | tee "$out/producer.log"

if [[ -n $fault ]]; then
  for ((i=0;i<120;i++)); do
    if ! kill -0 "$driver_pid" 2>/dev/null; then break; fi
    sleep 1
  done
  if kill -0 "$driver_pid" 2>/dev/null || ! grep -q '^WAO_INJECT_FAILURE ' "$out/stream.log"; then
    echo 'Requested fault was not reached. Use enough events and a smaller max-offsets value.' >&2
    exit 1
  fi
  grep -m1 '^WAO_INJECT_FAILURE ' "$out/stream.log"
  wait "$driver_pid" || true
else
  stop_job "$driver_pid"
fi
driver_pid=
printf 'Draining run %s from the same checkpoint\n' "$run"
"${processor[@]}" --mode drain --producer-receipt "$out/producer.json" 2>&1 | tee "$out/drain.log"
stop_job "$monitor_pid"
monitor_pid=
python3 infra/platform/monitor_replay.py "${args[@]}" --bootstrap kafka:29092 --endpoint http://minio:9000 \
  --out "$out/lag.jsonl" --once >> "$out/monitor.log" 2>&1

(
  set -a
  source /secrets/run/loader.env
  set +a
  python3 infra/platform/export_replay.py --snapshot-id "$snapshot" --run-id "$run" \
    --endpoint http://minio:9000 --out "$out/artifact"
)
env_file=/secrets/serving/connection.env
for attempt in load reload; do
  python3 -m serving.load_replay --manifest "$out/artifact/aggregate_manifest.json" \
    --endpoint http://clickhouse:8123 --env-file "$env_file" | tee "$out/$attempt.json"
done
history_run=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["run_id"])' "$history")
python3 -m serving.compare_hourly --snapshot "$snapshot" --history-run "$history_run" --replay-run "$run" \
  --endpoint http://clickhouse:8123 --env-file "$env_file" | tee "$out/hourly-compare.json"
if [[ ${WAO_REPLAY_SKIP_TOPN:-0} != 1 ]]; then
  "$spark" "${driver[@]}" "${connector[@]}" processing/compare_replay_topn.py --history "$history" \
    --producer-receipt "$out/producer.json" --replay-dir "$out/artifact" --out "$out/topn.json" \
    2>&1 | tee "$out/topn.log"
fi
python3 infra/platform/summarize_stream.py --receipt "$out/producer.json" --lag "$out/lag.jsonl" \
  > "$out/rate.json"
python3 infra/platform/replay_evidence.py "$out" > "$out/summary.json"
cat "$out/summary.json"
