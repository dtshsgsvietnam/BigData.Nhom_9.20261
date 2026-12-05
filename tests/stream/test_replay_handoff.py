"""Regression tests against the repository's real replay loader contract."""
import importlib.util
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from botocore.exceptions import ClientError
from processing.replay_common import (
    AGGREGATE_MANIFEST, COMPLETION_MARKER, HOURLY_DATA_FILE, HOURLY_KEYS,
    HOURLY_METRIC, HOURLY_VERSION, canonical, publish_aggregate, sha,
)
from processing.replay_stream import finalize
from serving.load_history import DATA_FILE, KEYS, METRIC, VERSION, manifest_input
from infra.platform.export_replay import export_artifact


class MemoryS3:
    """Create-only S3 stand-in; no real MinIO or Kafka service is involved."""
    def __init__(self):
        self.objects = {}
        self.writes = []
        self.fail_key = None

    def put_object(self, **kwargs):
        key = kwargs['Key']
        assert kwargs['IfNoneMatch'] == '*'
        if key == self.fail_key:
            raise RuntimeError('injected publication failure')
        if key in self.objects:
            raise ClientError({'ResponseMetadata': {'HTTPStatusCode': 412},
                               'Error': {'Code': 'PreconditionFailed'}}, 'PutObject')
        self.objects[key] = kwargs['Body']
        self.writes.append(key)

    def get_object(self, **kwargs):
        import io
        return {'Body': io.BytesIO(self.objects[kwargs['Key']])}


class HandoffTests(unittest.TestCase):
    prefix = 'outputs/replay/snap/run/'
    cp = 'checkpoints/replay/snap/run/'
    # Bytes-only tests check the manifest ABI, not Parquet serialization.
    data = b'bytes-for-manifest-check'

    def marker(self, data):
        return {'version': 'wao-stream-final-receipt-v1', 'snapshot_id': 'snap',
                'run_id': 'run', 'branch': 'replay', 'status': 'finalized',
                'schema_version': HOURLY_VERSION, 'parquet_key': self.prefix + HOURLY_DATA_FILE,
                'parquet_sha256': sha(data), 'rows': 1, 'views': 7, 'source_event_count': 1}

    def test_shared_loader_constants(self):
        self.assertEqual((HOURLY_DATA_FILE, HOURLY_KEYS, HOURLY_METRIC, HOURLY_VERSION),
                         (DATA_FILE, KEYS, METRIC, VERSION))

    def test_publish_retry_completion_last(self):
        client = MemoryS3()
        marker = self.marker(self.data)
        client.fail_key = self.prefix + COMPLETION_MARKER
        with self.assertRaises(RuntimeError):
            publish_aggregate(client, 'wao', self.prefix, self.data, marker)
        self.assertNotIn(self.prefix + COMPLETION_MARKER, client.objects)
        client.fail_key = None
        publish_aggregate(client, 'wao', self.prefix, self.data, marker)
        self.assertEqual(client.writes, [self.prefix + name for name in
                         (HOURLY_DATA_FILE, AGGREGATE_MANIFEST, 'stream_receipt.json', COMPLETION_MARKER)])
        before = dict(client.objects)
        publish_aggregate(client, 'wao', self.prefix, self.data, marker)
        self.assertEqual(client.objects, before)
        with self.assertRaises(ValueError):
            publish_aggregate(client, 'wao', self.prefix, b'changed', self.marker(b'changed'))
        self.assertEqual(client.objects, before)

    def test_real_loader_manifest_input_and_tampering(self):
        client = MemoryS3()
        publish_aggregate(client, 'wao', self.prefix, self.data, self.marker(self.data))
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for key, data in client.objects.items():
                file = root / key.removeprefix(self.prefix)
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_bytes(data)
            manifest = root / AGGREGATE_MANIFEST
            snap, run, file, dataset = manifest_input(manifest, branch='replay')
            self.assertEqual((snap, run, dataset['rows'], dataset['total_views']), ('snap', 'run', 1, 7))
            self.assertEqual(file, root / DATA_FILE)
            (root / COMPLETION_MARKER).unlink()
            with self.assertRaises(ValueError): manifest_input(manifest, branch='replay')
            (root / COMPLETION_MARKER).touch()
            file.write_bytes(b'x' * len(self.data))
            with self.assertRaisesRegex(ValueError, 'checksum'): manifest_input(manifest, branch='replay')

    @unittest.skipUnless(importlib.util.find_spec('pyarrow'), 'PyArrow not installed')
    def test_finalize_export_real_parquet(self):
        import pyarrow.parquet as pq
        client = MemoryS3()
        row = {'event_time': '2025-01-01T00:00:00Z', 'event_end_time': '2025-01-01T01:00:00Z',
               'project': 'en', 'views': 7, 'source_event_count': 1}
        receipt = {'version': 'wao-stream-producer-receipt-v1', 'snapshot_id': 'snap', 'run_id': 'run',
                   'topic': 'topic', 'sent': 1, 'acked': 1, 'end_offsets': {'0': 1},
                   'expected': [row], 'coverage': {}}
        layout = {'checkpoint_replay': self.cp, 'aggregate_replay': self.prefix}
        ledger = self.cp + 'partials/00000000000000000000.json'
        client.objects[ledger] = canonical({'batch_id': 0, 'rows': [row]})
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            producer = root / 'producer.json'
            producer.write_bytes(canonical(receipt))
            args = SimpleNamespace(snapshot_id='snap', run_id='run', topic='topic', producer_receipt=producer)
            with patch('processing.replay_stream.committed_offsets', return_value=(0, {'0': 1})), \
                 patch('processing.replay_stream.keys', return_value=[ledger]):
                finalize(args, client, 'wao', layout)
                finalize(args, client, 'wao', layout)
            success = self.prefix + COMPLETION_MARKER
            saved = client.objects.pop(success)
            with self.assertRaises(KeyError):
                export_artifact(client, 'wao', self.prefix, 'snap', 'run', root / 'incomplete')
            self.assertFalse((root / 'incomplete').exists())
            client.objects[success] = saved
            manifest = export_artifact(client, 'wao', self.prefix, 'snap', 'run', root / 'export')
            _, _, path, ds = manifest_input(manifest, branch='replay')
            actual = pq.ParquetFile(path).read().to_pylist()
            self.assertEqual((len(actual), ds['total_views'], actual[0]['source_event_count']), (1, 7, 1))
            self.assertEqual(actual[0]['status'], 'finalized')
            # A corrupt object must not create a consumable export.
            client.objects[self.prefix + HOURLY_DATA_FILE] = b'bad'
            with self.assertRaisesRegex(ValueError, 'checksum'):
                export_artifact(client, 'wao', self.prefix, 'snap', 'run', root / 'corrupt')
            self.assertFalse((root / 'corrupt').exists())


if __name__ == '__main__':
    unittest.main()
