"""Export completed STREAM Parquet with replay-loader read-only credentials.
Does not claim to create the unprovided serving.load_history artifact ABI.
"""
import argparse
import io
import json
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[2]; sys.path.insert(0,str(ROOT))
from processing.replay_common import paths, read_object, require, s3_client, sha, validator, write_local


def main():
    import pyarrow.parquet as pq
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--snapshot-id',required=True); p.add_argument('--run-id',required=True); p.add_argument('--endpoint',default='http://127.0.0.1:19000'); p.add_argument('--out',type=Path,required=True); a=p.parse_args()
    bucket,layout=paths(a.snapshot_id,a.run_id); prefix=layout['aggregate_replay']; s3=s3_client(a.endpoint)
    raw=read_object(s3,bucket,prefix+'stream_receipt.json'); marker=json.loads(raw)
    require((marker['version'],marker['snapshot_id'],marker['run_id'],marker['status'])==('wao-stream-final-receipt-v1',a.snapshot_id,a.run_id,'finalized'),'Invalid final receipt')
    require(marker['parquet_key']==prefix+'hourly.parquet','Invalid parquet path')
    data=read_object(s3,bucket,marker['parquet_key']); require(sha(data)==marker['parquet_sha256'],'Parquet checksum mismatch')
    rows=pq.read_table(io.BytesIO(data)).to_pylist(); seen=set()
    for row in rows:
        validator('hourly').validate(row); require((row['snapshot_id'],row['run_id'],row['branch'])==(a.snapshot_id,a.run_id,'replay'),'Wrong row identity')
        key=(row['event_time'],row['project']); require(key not in seen,'Duplicate output key'); seen.add(key)
    require(len(rows)==marker['rows'] and sum(r['views'] for r in rows)==marker['views'] and sum(r['source_event_count'] for r in rows)==marker['source_event_count'],'Final totals mismatch')
    a.out.mkdir(parents=True,exist_ok=False); write_local(a.out/'hourly.parquet',data); write_local(a.out/'stream_receipt.json',raw); print('PASS: verified STREAM export',a.out)

if __name__=='__main__': main()
