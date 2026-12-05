"""Shared helpers for the replay path; no changes to DATA's contract."""
import hashlib
import json
import os
from pathlib import Path
import re
from functools import lru_cache

ROOT = Path(__file__).resolve().parents[1]
MAX_I64 = 2**63 - 1
HOURLY_METRIC = 'hourly_project_views'
HOURLY_VERSION = 'pageviews-hourly-v1'
HOURLY_DATA_FILE = f'metric={HOURLY_METRIC}/part-00000.parquet'
HOURLY_KEYS = ['snapshot_id', 'run_id', 'branch', 'event_time', 'project', 'metric', 'access']
AGGREGATE_MANIFEST = 'aggregate_manifest.json'
COMPLETION_MARKER = '_SUCCESS'


def aggregate_manifest(snapshot, run, bucket, prefix, data, rows, views):
    """Build the finalized replay handoff consumed by serving.load_history.manifest_input.

    Only called after producer/offset reconciliation. No wall-clock fields: retries
    must generate identical bytes for the create-only MinIO publication.
    """
    identity(snapshot); identity(run)
    require(type(rows) is int and rows > 0, 'Empty aggregate cannot be loaded')
    require(type(views) is int and views >= 0, 'Invalid aggregate views')
    return {
        'manifest_version': 'aggregate-manifest-v1',
        'status': 'FINALIZED',
        'snapshot_id': snapshot, 'run_id': run, 'branch': 'replay',
        'storage': {'logical_uri': f's3://{bucket}/{prefix}',
                    'completion_marker': COMPLETION_MARKER},
        'datasets': {HOURLY_METRIC: {
            'schema_version': HOURLY_VERSION,
            'logical_keys': list(HOURLY_KEYS),
            'parquet_path': HOURLY_DATA_FILE,
            'logical_uri': f's3://{bucket}/{prefix}{HOURLY_DATA_FILE}',
            'size_bytes': len(data), 'sha256': sha(data),
            'rows': rows, 'total_views': views,
        }},
    }


def publish_aggregate(client, bucket, prefix, data, marker):
    """Publish data and metadata create-only, then the completion marker LAST."""
    require(marker['parquet_key'] == prefix + HOURLY_DATA_FILE, 'Wrong receipt path')
    require(marker['parquet_sha256'] == sha(data), 'Wrong receipt checksum')
    manifest = aggregate_manifest(marker['snapshot_id'], marker['run_id'], bucket,
                                  prefix, data, marker['rows'], marker['views'])
    put_once(client, bucket, prefix + HOURLY_DATA_FILE, data, 'application/octet-stream')
    put_once(client, bucket, prefix + AGGREGATE_MANIFEST, canonical(manifest) + b'\n')
    put_once(client, bucket, prefix + 'stream_receipt.json', canonical(marker) + b'\n')
    put_once(client, bucket, prefix + COMPLETION_MARKER, b'', 'application/octet-stream')
    return manifest



def require(ok, message):
    if not ok:
        raise ValueError(message)


def canonical(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf-8')


def sha(data):
    return hashlib.sha256(data).hexdigest()


def identity(value):
    require(isinstance(value, str) and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,127}', value), f'Invalid ID: {value!r}')
    return value


def paths(snapshot, run):
    identity(snapshot); identity(run)
    layout = json.loads(Path(os.getenv('WAO_STORAGE_LAYOUT', str(ROOT / 'config/storage-layout.json'))).read_text(encoding='utf-8'))
    return layout['bucket'], {k: v.format(snapshot_id=snapshot, run_id=run) for k,v in layout['namespaces'].items() if k != 'evidence'}


def s3_client(endpoint):
    import boto3
    from botocore.config import Config
    return boto3.client('s3', endpoint_url=endpoint, region_name=os.getenv('AWS_DEFAULT_REGION', 'us-east-1'), config=Config(signature_version='s3v4', s3={'addressing_style':'path'}, retries={'mode':'standard','max_attempts':5}))


def read_object(client, bucket, key):
    body = client.get_object(Bucket=bucket, Key=key)['Body']
    try:
        return body.read()
    finally:
        body.close()


def keys(client, bucket, prefix):
    for page in client.get_paginator('list_objects_v2').paginate(Bucket=bucket, Prefix=prefix):
        yield from (o['Key'] for o in page.get('Contents', []))


def put_once(client, bucket, key, payload, content_type='application/json'):
    """Retry-safe immutable write, including ambiguous successful PUT responses."""
    from botocore.exceptions import ClientError
    try:
        client.put_object(Bucket=bucket, Key=key, Body=payload, ContentType=content_type, IfNoneMatch='*')
    except ClientError as exc:
        if exc.response.get('ResponseMetadata', {}).get('HTTPStatusCode') not in (409, 412):
            raise
        require(read_object(client, bucket, key) == payload, f'Conflicting immutable object: {key}')


def write_local(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + '.tmp')
    with tmp.open('wb') as f:
        f.write(data); f.flush(); os.fsync(f.fileno())
    os.replace(tmp, path)


def emit(tag, obj):
    print(tag + ' ' + canonical(obj).decode('utf-8'), flush=True)


@lru_cache(maxsize=4)
def validator(kind):
    from jsonschema import Draft202012Validator
    contract = json.loads((ROOT / 'config/data-contract.json').read_text(encoding='utf-8'))
    schema = json.loads((ROOT / contract['schema_file']).read_text(encoding='utf-8'))
    return Draft202012Validator({'$schema':schema['$schema'], '$defs':schema['$defs'], '$ref':f'#/$defs/{kind}'})


def validate_wire(value, key, snapshot, run, *, include_page=False):
    from processing.contracts import validate_envelope, kafka_key
    def no_duplicates(pairs):
        obj = {}
        for k,v in pairs:
            require(k not in obj, f'Duplicate JSON field: {k}')
            obj[k] = v
        return obj
    require(value is not None and key is not None, 'Missing Kafka key/value')
    obj = json.loads(bytes(value).decode('utf-8'), object_pairs_hook=no_duplicates)
    validator('envelope').validate(obj)
    validate_envelope(obj)
    require((obj['snapshot_id'], obj['run_id'], obj['branch']) == (snapshot,run,'replay'), 'Wrong replay namespace in dedicated topic')
    require(obj['producer_sent_at_utc_ns'] is not None, 'Replay timestamp must be non-null')
    event = obj['event']
    expected = kafka_key(event)
    expected = expected if isinstance(expected, bytes) else expected.encode('utf-8')
    require(bytes(key) == expected, 'Kafka key mismatch')
    row = (event['event_id'], event['event_time'], event['event_end_time'], event['project'],
           event['views'], obj['producer_sent_at_utc_ns'])
    return (*row, event['page_title'], event['access']) if include_page else row
