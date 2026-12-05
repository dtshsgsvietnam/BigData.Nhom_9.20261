"""Summarize one run's independent lag samples; no fabricated or interpolated results."""
import argparse
import json
from pathlib import Path
import statistics


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--receipt',type=Path,required=True); p.add_argument('--lag',type=Path,required=True); a=p.parse_args()
    receipt=json.loads(a.receipt.read_text()); all_rows=[json.loads(x) for x in a.lag.read_text().splitlines() if x.strip()]; rows=sorted((r for r in all_rows if 'lag' in r),key=lambda r:r['utc_ns'])
    start=receipt['first_send_utc_ns']; end=receipt['finished_utc_ns']; active=[r for r in rows if start<=r['utc_ns']<=end]; drained=next((r for r in rows if r['utc_ns']>=end and r['lag']==0 and r['consumed']==receipt['acked']),None)
    slope=None
    if len(active)>=3:
        x=[(r['utc_ns']-active[0]['utc_ns'])/1e9 for r in active]; y=[r['lag'] for r in active]
        if len(set(x))>1: slope=statistics.linear_regression(x,y).slope
    result={'snapshot_id':receipt['snapshot_id'],'run_id':receipt['run_id'],'speed_factor':receipt['speed_factor'],'acked':receipt['acked'],'producer_duration_s':(end-start)/1e9,'producer_acked_per_s':receipt['acked']/max((end-start)/1e9,1e-9),'active_samples':len(active),'sample_errors':len(all_rows)-len(rows),'peak_lag':max((r['lag'] for r in rows),default=None),'active_lag_slope_records_per_s':slope,'active_consumed_per_s':((active[-1]['consumed']-active[0]['consumed'])/((active[-1]['utc_ns']-active[0]['utc_ns'])/1e9)) if len(active)>=2 and active[-1]['utc_ns']>active[0]['utc_ns'] else None,'observed_drain_seconds_after_producer':(drained['utc_ns']-end)/1e9 if drained else None,'drained_observed':drained is not None}
    print(json.dumps(result,indent=2))

if __name__=='__main__': main()
