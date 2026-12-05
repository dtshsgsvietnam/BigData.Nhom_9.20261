"""Compare two real STREAM exports, ignoring only run_id, not missing windows."""
import argparse
import json
from collections import Counter
from pathlib import Path


def load(path):
    import pyarrow.parquet as pq
    rows=pq.ParquetFile(path).read().to_pylist()
    counts=Counter((r['event_time'],r['project']) for r in rows)
    indexed={(r['event_time'],r['project']):{k:v for k,v in r.items() if k!='run_id'} for r in rows}
    return counts,indexed


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('baseline',type=Path); p.add_argument('recovered',type=Path); a=p.parse_args()
    bc,b=load(a.baseline); rc,r=load(a.recovered)
    missing=sorted(b.keys()-r.keys()); extra=sorted(r.keys()-b.keys()); changed=sorted(k for k in b.keys()&r.keys() if b[k]!=r[k]); duplicates=sum(v-1 for v in rc.values()); base_dups=sum(v-1 for v in bc.values())
    passed=not(missing or extra or changed or duplicates or base_dups) and bool(b)
    report={'status':'MATCH' if passed else 'MISMATCH','missing_windows':len({k[0] for k in missing}),'missing_project_windows':missing,'extra_project_windows':extra,'changed_project_windows':changed,'duplicate_output_keys':duplicates,'baseline_duplicate_output_keys':base_dups,'baseline_rows':sum(bc.values()),'recovered_rows':sum(rc.values()),'baseline_views':sum(x['views'] for x in b.values()),'recovered_views':sum(x['views'] for x in r.values()),'baseline_source_events':sum(x['source_event_count'] for x in b.values()),'recovered_source_events':sum(x['source_event_count'] for x in r.values())}
    print(json.dumps(report,indent=2)); raise SystemExit(0 if passed else 1)

if __name__=='__main__': main()
