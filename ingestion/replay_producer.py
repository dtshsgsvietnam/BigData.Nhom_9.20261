"""Replay an immutable MinIO snapshot into a new dedicated Kafka topic."""
import argparse
from collections import defaultdict
import json
import math
import os
from pathlib import Path
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from processing.replay_common import canonical, emit, paths, read_object, require, s3_client, sha, validator, write_local


def topic_watermarks(bootstrap, topic):
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({'bootstrap.servers':bootstrap, 'group.id':'wao-replay-inspect', 'enable.auto.commit':False})
    try:
        meta = c.list_topics(timeout=15)
        require(topic in meta.topics and not meta.topics[topic].error, f'Topic must be explicitly created: {topic}')
        return {str(p):c.get_watermark_offsets(TopicPartition(topic,p), timeout=15, cached=False) for p in meta.topics[topic].partitions}
    finally:
        c.close()


def replay(args):
    from confluent_kafka import Producer
    from ingestion.manifest import validate_raw_manifest
    if (ROOT / "processing/parser.py").is_file():
        from processing.parser import iter_parsed_file
    else:
        from ingestion.parser import iter_parsed_file
    from processing.contracts import envelope, validate_envelope, kafka_key, utc
    require(math.isfinite(args.speed_factor) and args.speed_factor >= 0, 'speed-factor must be finite and >=0 (0 means unlimited)')
    require(not args.receipt.exists(), 'Receipt already exists; use a fresh run/topic')
    bucket, layout = paths(args.snapshot_id,args.run_id)
    s3 = s3_client(args.endpoint)
    prefix = layout['raw']
    raw = read_object(s3,bucket,prefix+'manifest.json')
    manifest = validate_raw_manifest(json.loads(raw))
    require(manifest['manifest_version']=='raw-manifest-v1' and manifest['snapshot_id']==args.snapshot_id, 'Wrong manifest identity/version')
    files = sorted(manifest['files'], key=lambda f:f['event_time'])
    require(all(f['status']=='present' for f in files), 'Manifest contains non-present file entry')
    require(all(len(f['sha256'])==64 and all(c in '0123456789abcdef' for c in f['sha256']) for f in files), 'Invalid manifest checksum')
    marks = topic_watermarks(args.bootstrap,args.topic)
    require(bool(marks) and all(tuple(x)==(0,0) for x in marks.values()), 'Replay requires a new empty dedicated topic')
    ends = {p:0 for p in marks}
    errors=[]; acked=0; sent=0
    p = Producer({'bootstrap.servers':args.bootstrap,'enable.idempotence':True,'acks':'all','linger.ms':10,'compression.type':'lz4','delivery.timeout.ms':120000})
    def delivered(err,msg):
        nonlocal acked
        if err:
            errors.append(str(err)); return
        acked += 1
        part=str(msg.partition()); ends[part]=max(ends[part],msg.offset()+1)
    def poll():
        p.poll(0)
        require(not errors, f'Kafka delivery failed: {errors[:3]}')
    totals=defaultdict(lambda:[0,0]); reports=[]
    origin=utc(files[0]['event_time']); anchor=None; first_send_ns=None
    started_ns=time.time_ns(); last_log=time.monotonic(); last_acked=0
    with tempfile.TemporaryDirectory(prefix='wao-replay-',dir=args.spool_dir) as d:
        for item in files:
            fpath=Path(d)/item['name']; spool=Path(d)/'events.ndjson'
            with fpath.open('wb') as f:
                s3.download_fileobj(bucket,prefix+item['name'],f)
            require(fpath.stat().st_size==item['size_bytes'], f'Size mismatch: {item["name"]}')
            stats={}; n=0
            # Full preparse validates checksum and gzip CRC before any event of this file is emitted.
            with spool.open('wb') as out:
                for status,event in iter_parsed_file(fpath,filename=item['name'],expected_sha256=item['sha256'],deduplicate=True,stats_out=stats):
                    if status!='accepted': continue
                    validator('event').validate(event)
                    out.write(canonical(event)+b'\n'); n+=1
                    k=(event['event_time'],event['event_end_time'],event['project'])
                    totals[k][0]+=event['views']; totals[k][1]+=1
            require(n==stats['accepted'], 'Parser count mismatch')
            if anchor is None: anchor=time.monotonic()
            delta=(utc(item['event_time'])-origin).total_seconds()
            with spool.open('rb') as inp:
                for i,line in enumerate(inp):
                    if args.speed_factor:
                        due=anchor+(delta+3600*i/max(n,1))/args.speed_factor
                        while due>time.monotonic():
                            p.poll(min(0.2,max(0,due-time.monotonic())))
                            require(not errors, f'Kafka delivery failed: {errors[:3]}')
                    event=json.loads(line)
                    key=kafka_key(event)
                    while True:
                        ts=time.time_ns()
                        env=envelope(event,args.snapshot_id,args.run_id,'replay',ts)
                        validate_envelope(env)
                        try:
                            p.produce(args.topic,key=key,value=canonical(env),on_delivery=delivered)
                            if first_send_ns is None: first_send_ns=ts
                            sent+=1; break
                        except BufferError:
                            p.poll(0.2); require(not errors, f'Kafka delivery failed: {errors[:3]}')
                    poll()
                    now=time.monotonic()
                    if now-last_log>=5:
                        emit('WAO_PRODUCER_RATE',{'utc_ns':time.time_ns(),'sent':sent,'acked':acked,'acked_per_s':(acked-last_acked)/(now-last_log)})
                        last_log=now; last_acked=acked
            reports.append(stats); emit('WAO_FILE',stats)
            fpath.unlink(); spool.unlink()
    require(p.flush(180)==0 and not errors and sent==acked, f'Unacknowledged events: {sent-acked}; {errors[:3]}')
    require(sent>0,'No accepted records; no finalized aggregate')
    final_marks=topic_watermarks(args.bootstrap,args.topic)
    require(set(final_marks)==set(ends) and all(tuple(final_marks[k])==(0,v) for k,v in ends.items()), 'Topic offsets changed unexpectedly or retention removed records')
    require(sum(ends.values())==acked, 'Topic offsets do not match acknowledged records')
    finished_ns=time.time_ns()
    receipt={'version':'wao-stream-producer-receipt-v1','snapshot_id':args.snapshot_id,'run_id':args.run_id,'topic':args.topic,'manifest_sha256':sha(raw),'speed_factor':args.speed_factor,'started_utc_ns':started_ns,'first_send_utc_ns':first_send_ns,'finished_utc_ns':finished_ns,'sent':sent,'acked':acked,'end_offsets':ends,'coverage':manifest.get('utc_window'),'synthetic':manifest.get('synthetic'),'file_reports':reports,'expected':[{'event_time':k[0],'event_end_time':k[1],'project':k[2],'views':v[0],'source_event_count':v[1]} for k,v in sorted(totals.items())]}
    write_local(args.receipt,canonical(receipt)+b'\n')
    emit('WAO_PRODUCER_DONE',{'acked':acked,'seconds':(finished_ns-first_send_ns)/1e9,'acked_per_s':acked/max((finished_ns-first_send_ns)/1e9,1e-9),'receipt':str(args.receipt)})


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--snapshot-id',required=True); p.add_argument('--run-id',required=True); p.add_argument('--topic',required=True)
    p.add_argument('--bootstrap',default=os.getenv('WAO_KAFKA_BOOTSTRAP','127.0.0.1:19092'))
    p.add_argument('--endpoint',default=os.getenv('WAO_S3_ENDPOINT','http://127.0.0.1:19000'))
    p.add_argument('--speed-factor',type=float,default=3600); p.add_argument('--spool-dir',default=None); p.add_argument('--receipt',type=Path,required=True)
    replay(p.parse_args())

if __name__=='__main__': main()
