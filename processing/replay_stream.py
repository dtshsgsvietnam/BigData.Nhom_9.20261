"""Spark 3.5 replay micro-batch aggregation, checkpoint recovery, finite-run finalization."""
import argparse
from collections import defaultdict
import io
import json
import os
from pathlib import Path
import sys
import time

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from processing.replay_common import (MAX_I64, canonical, emit, keys, paths, put_once, read_object, require, s3_client, sha, validate_wire, validator)


def make_spark(args):
    from pyspark.sql import SparkSession
    from urllib.parse import urlsplit
    endpoint=urlsplit(args.endpoint)
    require(endpoint.scheme in ('http','https') and endpoint.netloc, 'Invalid S3 endpoint')
    return (SparkSession.builder.appName(f'wao-replay-{args.run_id}')
            .config('spark.sql.session.timeZone','UTC')
            .config('spark.sql.ansi.enabled','true')
            .config('spark.sql.shuffle.partitions',str(args.shuffle_partitions))
            .config('spark.hadoop.fs.s3a.endpoint',args.endpoint)
            .config('spark.hadoop.fs.s3a.path.style.access','true')
            .config('spark.hadoop.fs.s3a.directory.marker.retention','keep')
            .config('spark.hadoop.fs.s3a.connection.ssl.enabled',str(endpoint.scheme=='https').lower())
            .config('spark.hadoop.fs.s3a.aws.credentials.provider','com.amazonaws.auth.EnvironmentVariableCredentialsProvider')
            .config('spark.sql.streaming.asyncProgressTrackingEnabled','false')
            .getOrCreate())


def committed_offsets(s3,bucket,cp,topic):
    prefix=cp+'spark/commits/'
    ids=[int(k[len(prefix):]) for k in keys(s3,bucket,prefix) if k[len(prefix):].isdigit()]
    require(ids,'No committed Spark micro-batch')
    last=max(ids)
    lines=read_object(s3,bucket,cp+f'spark/offsets/{last}').decode().splitlines()
    require(len(lines)==3 and lines[0]=='v1','Unexpected Spark 3.5 offset log; inspect checkpoint')
    source=json.loads(lines[2]); require(set(source)=={topic},'Unexpected topic in checkpoint')
    return last,{str(k):int(v) for k,v in source[topic].items()}


def merge_partials(partials):
    result=defaultdict(lambda:[0,0])
    for batch in partials:
        for row in batch['rows']:
            k=(row['event_time'],row['event_end_time'],row['project'])
            result[k][0]+=row['views']; result[k][1]+=row['source_event_count']
    return [{'event_time':k[0],'event_end_time':k[1],'project':k[2],'views':v[0],'source_event_count':v[1]} for k,v in sorted(result.items())]


def finalize(args,s3,bucket,layout):
    import pyarrow as pa
    import pyarrow.parquet as pq
    cp=layout['checkpoint_replay']; dest=layout['aggregate_replay']
    raw=args.producer_receipt.read_bytes(); receipt=json.loads(raw)
    require(receipt['version']=='wao-stream-producer-receipt-v1','Invalid producer receipt version')
    require((receipt['snapshot_id'],receipt['run_id'],receipt['topic'])==(args.snapshot_id,args.run_id,args.topic),'Receipt identity mismatch')
    require(receipt['sent']==receipt['acked']>0,'Producer did not complete successfully')
    last,ends=committed_offsets(s3,bucket,cp,args.topic)
    require(ends==receipt['end_offsets'],f'Committed offsets {ends} != producer ends {receipt["end_offsets"]}')
    prefix=cp+'partials/'
    actual={k for k in keys(s3,bucket,prefix)}
    expected={prefix+f'{i:020d}.json' for i in range(last+1)}
    require(actual==expected,f'Batch ledger does not match committed range: missing={len(expected-actual)}, extra={len(actual-expected)}')
    def partials():
        for i in range(last+1):
            part=json.loads(read_object(s3,bucket,prefix+f'{i:020d}.json'))
            require(part['batch_id']==i,'Ledger batch ID mismatch')
            yield part
    rows=merge_partials(partials())
    require(rows==receipt['expected'],'Aggregates differ from producer oracle (missing/duplicate windows, records or views)')
    require(sum(x['source_event_count'] for x in rows)==receipt['acked'],'Accepted count differs from producer ACK count')
    final=[]
    for row in rows:
        record={'schema_version':'pageviews-hourly-v1','metric':'hourly_project_views','snapshot_id':args.snapshot_id,'run_id':args.run_id,'branch':'replay',**row,'access':'all','status':'finalized'}
        require(0<=record['views']<=MAX_I64 and 1<=record['source_event_count']<=MAX_I64,'Aggregate exceeds int64')
        validator('hourly').validate(record); final.append(record)
    # Logical UTC strings, int64. Physical loader ABI still needs confirmation with load_history.py.
    fields=['schema_version','metric','snapshot_id','run_id','branch','event_time','event_end_time','project','access','views','source_event_count','status']
    schema=pa.schema([pa.field(k,pa.int64() if k in ('views','source_event_count') else pa.string(),nullable=False) for k in fields])
    table=pa.Table.from_pylist(final,schema=schema)
    buf=io.BytesIO(); pq.write_table(table,buf,compression='snappy'); data=buf.getvalue()
    require(pq.read_table(io.BytesIO(data)).to_pylist()==table.to_pylist(),'Parquet round-trip mismatch')
    put_once(s3,bucket,dest+'hourly.parquet',data,'application/octet-stream')
    # This is a STREAM completion receipt, NOT an assumed loader output_manifest.json.
    marker={'version':'wao-stream-final-receipt-v1','snapshot_id':args.snapshot_id,'run_id':args.run_id,'branch':'replay','topic':args.topic,'status':'finalized','schema_version':'pageviews-hourly-v1','parquet_key':dest+'hourly.parquet','parquet_sha256':sha(data),'producer_receipt_sha256':sha(raw),'last_committed_batch':last,'end_offsets':ends,'rows':len(final),'views':sum(x['views'] for x in final),'source_event_count':sum(x['source_event_count'] for x in final),'coverage':receipt['coverage'],'missing_expected_windows':0,'duplicate_output_keys':0}
    put_once(s3,bucket,dest+'stream_receipt.json',canonical(marker)+b'\n')
    emit('WAO_FINALIZED',{**marker,'observed_utc_ns':time.time_ns()})


def run(args):
    from pyspark.sql import functions as F, types as T
    from pyspark.sql.streaming import StreamingQueryListener
    require(args.shuffle_partitions>0 and args.max_offsets>0,'Invalid Spark limits')
    require(args.mode!='drain' or args.producer_receipt is not None,'Drain requires --producer-receipt')
    require(args.mode!='drain' or args.producer_receipt.is_file(),'Producer receipt is missing')
    bucket,layout=paths(args.snapshot_id,args.run_id)
    s3=s3_client(args.endpoint); cp=layout['checkpoint_replay']; dest=layout['aggregate_replay']
    config={'version':'wao-stream-plan-v1','snapshot_id':args.snapshot_id,'run_id':args.run_id,'topic':args.topic,'shuffle_partitions':args.shuffle_partitions,'max_offsets':args.max_offsets,'schema_version':'pageviews-event-v1','dedup':'event_id-no-watermark'}
    put_once(s3,bucket,cp+'stream_plan.json',canonical(config))
    if dest+'stream_receipt.json' in set(keys(s3,bucket,dest)):
        require(args.mode=='drain','Run already finalized')
        finalize(args,s3,bucket,layout); return
    spark=make_spark(args)
    class Progress(StreamingQueryListener):
        def onQueryStarted(self,event):
            emit('WAO_QUERY_START',{'id':str(event.id),'run_id':str(event.runId),'utc_ns':time.time_ns()})
        def onQueryProgress(self,event):
            emit('WAO_PROGRESS',json.loads(event.progress.json))
        def onQueryTerminated(self,event):
            emit('WAO_QUERY_END',{'id':str(event.id),'run_id':str(event.runId),'exception':event.exception,'utc_ns':time.time_ns()})
        def onQueryIdle(self,event): pass
    listener=Progress(); spark.streams.addListener(listener)
    schema=T.StructType([T.StructField(n,t,False) for n,t in [
        ('event_id',T.StringType()),('event_time',T.StringType()),('event_end_time',T.StringType()),('project',T.StringType()),('views',T.LongType()),('sent_ns',T.LongType())]])
    snapshot,run_id=args.snapshot_id,args.run_id
    def decode(value,key):
        # Exceptions intentionally abort the batch: never silently drop corrupted in-scope events.
        return validate_wire(value,key,snapshot,run_id)
    parse=F.udf(decode,schema)
    source=(spark.readStream.format('kafka').option('kafka.bootstrap.servers',args.bootstrap)
            .option('subscribe',args.topic).option('startingOffsets','earliest').option('failOnDataLoss','true')
            .option('maxOffsetsPerTrigger',args.max_offsets).load())
    events=source.select(parse(F.col('value'),F.col('key')).alias('event')).select('event.*')
    unique=events.dropDuplicates(['event_id']) # exact within a finite run; state grows with unique IDs
    def process(batch,batch_id):
        batch_id=int(batch_id); before=time.time_ns()
        # Single action consumes the full stateful micro-batch, including on retries.
        groups=(batch.withColumn('age_ms',(F.lit(before)-F.col('sent_ns'))/F.lit(1e6))
                .groupBy('event_time','event_end_time','project')
                .agg(F.sum(F.col('views').cast('decimal(38,0)')).alias('views'),F.count('*').alias('source_event_count'),F.expr('percentile_approx(age_ms, 0.95, 1000)').alias('p95_ms'))
                .collect())
        rows=[{'event_time':r.event_time,'event_end_time':r.event_end_time,'project':r.project,'views':int(r.views),'source_event_count':int(r.source_event_count)} for r in groups]
        rows.sort(key=lambda r:(r['event_time'],r['event_end_time'],r['project']))
        # Only deterministic aggregate content is in the immutable retry ledger.
        put_once(s3,bucket,cp+f'partials/{batch_id:020d}.json',canonical({'batch_id':batch_id,'rows':rows}))
        emit('WAO_BATCH',{'batch_id':batch_id,'utc_ns':time.time_ns(),'unique_rows':sum(r['source_event_count'] for r in rows),'group_rows':len(rows),'max_group_p95_queue_age_ms':max((r.p95_ms for r in groups),default=None),'sink_seconds':(time.time_ns()-before)/1e9,'partial_rows':rows})
        # Opt-in deterministic failure injection, only after the idempotent ledger write, before Spark commit.
        if args.fail_after_batch==batch_id:
            emit('WAO_INJECT_FAILURE',{'batch_id':batch_id,'utc_ns':time.time_ns()})
            os._exit(97)
    writer=(unique.writeStream.outputMode('append').foreachBatch(process)
            .option('checkpointLocation',f's3a://{bucket}/{cp}spark/'))
    query=None
    try:
        if args.mode=='drain': writer=writer.trigger(availableNow=True)
        else: writer=writer.trigger(processingTime=args.trigger)
        query=writer.start(); query.awaitTermination()
        if args.mode=='drain': finalize(args,s3,bucket,layout)
    finally:
        if query is not None and query.isActive: query.stop()
        spark.streams.removeListener(listener); spark.stop()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--snapshot-id',required=True); p.add_argument('--run-id',required=True); p.add_argument('--topic',required=True)
    p.add_argument('--endpoint',default=os.getenv('WAO_S3_ENDPOINT','http://minio:9000'))
    p.add_argument('--bootstrap',default=os.getenv('WAO_KAFKA_BOOTSTRAP','kafka:29092'))
    p.add_argument('--mode',choices=['stream','drain'],default='stream'); p.add_argument('--producer-receipt',type=Path)
    p.add_argument('--trigger',default='5 seconds'); p.add_argument('--max-offsets',type=int,default=50000); p.add_argument('--shuffle-partitions',type=int,default=4)
    p.add_argument('--fail-after-batch',type=int,default=None)
    run(p.parse_args())

if __name__=='__main__': main()
