"""Render run-scoped copies of the supplied IAM policies. PLATFORM applies them."""
import argparse
import json
from pathlib import Path
import sys
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT))
from processing.replay_common import identity


def render(template,snapshot,run):
    identity(snapshot); identity(run)
    doc=json.loads(template.read_text().replace('pb005-fixture-v1','{SNAPSHOT}').replace('pb105-local-004','{RUN}').replace('{SNAPSHOT}',snapshot).replace('{RUN}',run))
    for stmt in doc['Statement']:
        if stmt.get('Sid')=='ListScopedPrefixes':
            p=stmt['Condition']['StringLike']['s3:prefix']
            # S3A may query the directory itself without its trailing slash.
            p.extend(x[:-2] for x in p.copy() if x.endswith('/*'))
        if stmt.get('Effect')=='Allow' and stmt.get('Action')==['s3:GetObject']:
            resources=stmt['Resource']
            resources.extend(x[:-2] for x in resources.copy() if x.endswith('/*'))
    return doc


def main():
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--snapshot-id',required=True); p.add_argument('--run-id',required=True); p.add_argument('--out',type=Path,required=True); a=p.parse_args()
    a.out.mkdir(parents=True,exist_ok=False)
    for template in sorted(Path(__file__).with_name('stream-policy-templates').glob('*.json')):
        (a.out/template.name).write_text(json.dumps(render(template,a.snapshot_id,a.run_id),indent=2)+'\n')

if __name__=='__main__': main()
