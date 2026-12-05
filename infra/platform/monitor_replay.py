"""Independent wall-clock lag samples: broker high offsets minus Spark committed offsets."""
import argparse
import json
import os
from pathlib import Path
import sys
import time
ROOT=Path(__file__).resolve().parents[2]; sys.path.insert(0,str(ROOT))
from ingestion.replay_producer import topic_watermarks
from processing.replay_common import keys, paths, s3_client, require
from processing.replay_stream import committed_offsets


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--snapshot-id',required=True); p.add_argument('--run-id',required=True); p.add_argument('--topic',required=True)
    p.add_argument('--bootstrap',default='127.0.0.1:19092'); p.add_argument('--endpoint',default='http://127.0.0.1:19000'); p.add_argument('--interval',type=float,default=5); p.add_argument('--out',type=Path,required=True)
    p.add_argument('--once',action='store_true',help='Observe one sample and exit')
    a=p.parse_args(); require(a.interval>0,'Interval must be positive'); bucket,layout=paths(a.snapshot_id,a.run_id); cp=layout['checkpoint_replay']; s3=s3_client(a.endpoint)
    a.out.parent.mkdir(parents=True,exist_ok=True)
    previous=None
    with a.out.open('a',encoding='utf-8',buffering=1) as f:
        while True:
            sample_started_ns=time.time_ns()
            try:
                # Read committed offset first so concurrently produced messages do not yield false negative lag.
                prefix=cp+'spark/commits/'
                if any(k[len(prefix):].isdigit() for k in keys(s3,bucket,prefix)):
                    batch,ends=committed_offsets(s3,bucket,cp,a.topic)
                else: batch,ends=-1,{}
                marks=topic_watermarks(a.bootstrap,a.topic)
                require(all(lo==0 for lo,hi in marks.values()),'Kafka retention advanced the earliest offset')
                high={k:v[1] for k,v in marks.items()}; ends={k:ends.get(k,0) for k in high}
                require(all(high[k]>=ends[k] for k in high),'Committed offsets exceed broker high offsets')
                observed_ns=time.time_ns()
                sample={'utc_ns':observed_ns,'sample_started_utc_ns':sample_started_ns,
                        'snapshot_id':a.snapshot_id,'run_id':a.run_id,'topic':a.topic,
                        'batch_id':batch,'high':high,'committed':ends,'produced':sum(high.values()),'consumed':sum(ends.values()),'lag':sum(high[k]-ends[k] for k in high)}
                if previous:
                    dt=(observed_ns-previous['utc_ns'])/1e9
                    if dt>0:
                        sample.update(produced_per_s=(sample['produced']-previous['produced'])/dt,consumed_per_s=(sample['consumed']-previous['consumed'])/dt)
                previous=sample
            except Exception as exc:
                sample={'utc_ns':time.time_ns(),'sample_started_utc_ns':sample_started_ns,
                        'snapshot_id':a.snapshot_id,'run_id':a.run_id,'topic':a.topic,'error':str(exc)}
            print(json.dumps(sample),flush=True); f.write(json.dumps(sample)+'\n')
            if a.once:
                return
            time.sleep(a.interval)

if __name__=='__main__':
    try: main()
    except KeyboardInterrupt: pass
