"""Unit tests of STREAM-specific logic; run from actual repo root."""
import importlib.util
import json
from pathlib import Path
import unittest
from unittest.mock import patch
from processing.replay_common import canonical, identity, put_once, validator
from processing.replay_stream import merge_partials, committed_offsets
from botocore.exceptions import ClientError
ROOT=Path(__file__).resolve().parents[2]

class Tests(unittest.TestCase):
    def test_ids(self):
        self.assertEqual(identity('abc-001'),'abc-001')
        for bad in ['../x','a/b','', '.', 'x y']:
            with self.assertRaises(ValueError): identity(bad)
    def test_schema(self):
        row={'schema_version':'pageviews-hourly-v1','metric':'hourly_project_views','snapshot_id':'snap','run_id':'run','branch':'replay','event_time':'2025-01-01T00:00:00Z','event_end_time':'2025-01-01T01:00:00Z','project':'en','access':'all','views':0,'source_event_count':1,'status':'finalized'}
        self.assertTrue(validator('hourly').is_valid(row))
        self.assertFalse(validator('hourly').is_valid({**row,'status':'partial'}))
        self.assertFalse(validator('hourly').is_valid({**row,'views':2**63}))
        self.assertFalse(validator('hourly').is_valid({**row,'source_event_count':0}))
        self.assertFalse(validator('hourly').is_valid({**row,'extra':1}))
    def test_partial_merge(self):
        row={'event_time':'2025-01-01T00:00:00Z','event_end_time':'2025-01-01T01:00:00Z','project':'en','views':7,'source_event_count':1}
        merged=merge_partials([{'rows':[row]},{'rows':[dict(row,views=3,source_event_count=2)]},{'rows':[]}])
        self.assertEqual(merged,[dict(row,views=10,source_event_count=3)])
    def test_canonical(self):
        self.assertEqual(canonical({'b':1,'a':'Việt'}),canonical({'a':'Việt','b':1}))
    def test_immutable_retry(self):
        class Client:
            def put_object(self,**kwargs):
                self.asserted=kwargs['IfNoneMatch']; raise ClientError({'ResponseMetadata':{'HTTPStatusCode':412},'Error':{'Code':'PreconditionFailed'}},'PutObject')
        c=Client()
        with patch('processing.replay_common.read_object',return_value=b'a'):
            put_once(c,'wao','k',b'a')
            self.assertEqual(c.asserted,'*')
            with self.assertRaises(ValueError): put_once(c,'wao','k',b'b')
    def test_offsets(self):
        with patch('processing.replay_stream.keys',return_value=iter(['cp/spark/commits/0','cp/spark/commits/2','cp/spark/commits/.2.crc'])), patch('processing.replay_stream.read_object',return_value=b'v1\n{}\n{"topic":{"0":25,"1":3}}'):
            self.assertEqual(committed_offsets(None,'wao','cp/','topic'),(2,{'0':25,'1':3}))
    def test_policy_scope(self):
        path=ROOT/'infra/platform/render_stream_policies.py'; spec=importlib.util.spec_from_file_location('policy',path); mod=importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
        doc=mod.render(path.with_name('stream-policy-templates')/'replay-processor.json','snap','run')
        deletes=[res for s in doc['Statement'] if s['Effect']=='Allow' and 's3:DeleteObject' in s['Action'] for res in s['Resource']]
        self.assertEqual(deletes,['arn:aws:s3:::wao/checkpoints/replay/snap/run/*'])
        self.assertNotIn('pb005-fixture-v1',json.dumps(doc))

if __name__=='__main__': unittest.main()
