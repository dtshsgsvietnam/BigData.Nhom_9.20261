"""Start the DATA entry points without changing DATA code or schemas."""

import argparse
import json
from pathlib import Path

from processing.batch_aggregates import build_batch_aggregates
from processing.batch_curated import build_curated


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--curated-run", required=True)
    parser.add_argument("--aggregate-run", required=True)
    parser.add_argument("--spark-staging-endpoint")
    args = parser.parse_args()
    curated = build_curated(args.manifest, args.output_root, args.curated_run, engine="spark",
                            spark_staging_endpoint=args.spark_staging_endpoint)
    aggregate = build_batch_aggregates(Path(curated["storage"]["local_dir"]), args.output_root, run_id=args.aggregate_run)
    print("WAO_BATCH_CHECK " + json.dumps({
        "snapshot_id": curated["snapshot_id"],
        "spark_app_id": curated["engine_meta"]["spark_app_id"],
        "spark_version": curated["engine_meta"]["spark_version"],
        "curated_rows": curated["verification"]["accepted_records"],
        "curated_views": curated["verification"]["total_views"],
        "aggregate": aggregate["datasets"]["hourly_project_views"],
        "aggregate_dir": aggregate["storage"]["local_dir"],
    }), flush=True)
