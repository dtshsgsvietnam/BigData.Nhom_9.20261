#!/bin/bash
# Start with wao-spark-access set to the history processor for the curated run.
set -euo pipefail

snapshot=${1:?snapshot ID}
curated_run=${2:?curated run ID}
history_run=${3:?history aggregate run ID}
for id in "$snapshot" "$curated_run" "$history_run"; do [[ $id =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ ]]; done
raw="/workspace/raw/$snapshot"
store=/workspace/store
curated="$store/wao/curated/history/$snapshot/$curated_run"
aggregate="$store/wao/outputs/history/$snapshot/$history_run"
out="/workspace/history/$history_run"
mkdir -p /workspace/history
mkdir "$out"
python3 -m infra.platform.kubernetes.fetch_snapshot --snapshot "$snapshot" --out "$raw"

/opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-cores 1 --executor-memory 768m \
  --total-executor-cores "${WAO_SPARK_CORES:-2}" --driver-memory "${WAO_BATCH_DRIVER_MEMORY:-3g}" \
  --conf spark.driver.host=wao-runner --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.driver.port=7078 --conf spark.blockManager.port=7079 \
  --conf spark.executorEnv.PYTHONPATH=/repo:/opt/wao-stream-deps \
  infra/platform/spark/batch_entry.py --manifest "$raw/manifest.json" --output-root "$store" \
  --curated-run "$curated_run" --aggregate-run "$history_run" --spark-staging-endpoint http://minio:9000 \
  2>&1 | tee "$out/batch.log"

python3 -m processing.quality --curated-dir "$curated" --raw-manifest "$raw/manifest.json" --out "$out/quality.json" \
  > "$out/quality.log"
python3 -m processing.analytics --aggregate-dir "$aggregate" --quality-report "$out/quality.json" \
  --out "$out/analytics.json" > "$out/analytics.log"
env_file=/secrets/serving/connection.env
for loader in load_history load_history_pages; do
  python3 -m "serving.$loader" --manifest "$aggregate/aggregate_manifest.json" \
    --endpoint http://clickhouse:8123 --env-file "$env_file" | tee "$out/$loader.json"
done
if [[ ${WAO_LOAD_DETAIL:-0} == 1 ]]; then
  python3 -m serving.load_pageview_detail --manifest "$curated/output_manifest.json" \
    --endpoint http://clickhouse:8123 --env-file "$env_file" | tee "$out/load-detail.json"
fi
if [[ $# -eq 5 ]]; then
  python3 -m processing.attention --aggregate-dir "$aggregate" --quality-report "$out/quality.json" \
    --analysis-start-utc "$4" --analysis-end-utc "$5" --out-dir "$out/attention" > "$out/attention.log"
  python3 -m serving.load_attention --summary "$out/attention/attention_summary.json" \
    --endpoint http://clickhouse:8123 --env-file "$env_file" | tee "$out/load-attention.json"
fi
