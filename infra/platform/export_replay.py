"""Export a finalized STREAM artifact using replay-loader read-only credentials."""
import argparse
import io
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from processing.replay_common import (
    AGGREGATE_MANIFEST, COMPLETION_MARKER, HOURLY_DATA_FILE, HOURLY_VERSION,
    aggregate_manifest, paths, read_object, require, s3_client, sha, validator, write_local,
)
from serving.load_history import manifest_input


def export_artifact(s3, bucket, prefix, snapshot, run, out):
    import pyarrow.parquet as pq

    # No artifact is consumable before the producer/processor handoff commits.
    success = read_object(s3, bucket, prefix + COMPLETION_MARKER)
    manifest_raw = read_object(s3, bucket, prefix + AGGREGATE_MANIFEST)
    raw = read_object(s3, bucket, prefix + 'stream_receipt.json')
    marker = json.loads(raw)
    require((marker['version'], marker['snapshot_id'], marker['run_id'], marker['branch'],
             marker['status'], marker['schema_version']) ==
            ('wao-stream-final-receipt-v1', snapshot, run, 'replay', 'finalized', HOURLY_VERSION),
            'Invalid final receipt')
    require(marker['parquet_key'] == prefix + HOURLY_DATA_FILE, 'Invalid parquet path')
    data = read_object(s3, bucket, marker['parquet_key'])
    require(sha(data) == marker['parquet_sha256'], 'Parquet checksum mismatch')
    rows = pq.read_table(io.BytesIO(data)).to_pylist()
    seen = set()
    for row in rows:
        validator('hourly').validate(row)
        require((row['snapshot_id'], row['run_id'], row['branch']) == (snapshot, run, 'replay'),
                'Wrong row identity')
        key = (row['event_time'], row['project'])
        require(key not in seen, 'Duplicate output key')
        seen.add(key)
    require(len(rows) == marker['rows'] and sum(r['views'] for r in rows) == marker['views']
            and sum(r['source_event_count'] for r in rows) == marker['source_event_count'],
            'Final totals mismatch')
    expected = aggregate_manifest(snapshot, run, bucket, prefix, data, len(rows), marker['views'])
    require(json.loads(manifest_raw) == expected, 'Aggregate manifest differs from verified data/receipt')

    out = Path(out)
    out.mkdir(parents=True, exist_ok=False)
    write_local(out / HOURLY_DATA_FILE, data)
    write_local(out / AGGREGATE_MANIFEST, manifest_raw)
    write_local(out / 'stream_receipt.json', raw)
    write_local(out / COMPLETION_MARKER, success)
    try:
        # Actual repository loader ABI, not a simulated replacement.
        manifest_input(out / AGGREGATE_MANIFEST, branch='replay')
    except Exception:
        (out / COMPLETION_MARKER).unlink(missing_ok=True)
        raise
    return out / AGGREGATE_MANIFEST


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--snapshot-id', required=True)
    p.add_argument('--run-id', required=True)
    p.add_argument('--endpoint', default='http://127.0.0.1:19000')
    p.add_argument('--out', type=Path, required=True)
    a = p.parse_args()
    bucket, layout = paths(a.snapshot_id, a.run_id)
    manifest = export_artifact(s3_client(a.endpoint), bucket, layout['aggregate_replay'],
                               a.snapshot_id, a.run_id, a.out)
    print('PASS: verified STREAM export', manifest)


if __name__ == '__main__':
    main()
