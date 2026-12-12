"""Show 2 -> 1 -> 2 Spark workers during one rate-limited Kafka replay on kind."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from datetime import datetime, timezone
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
LAB = ROOT / 'data/platform-lab'
NS = 'wao-month-benchmark'
SNAPSHOT = 'month-rate-quarterhour'
HISTORY = f'/workspace/store/wao/outputs/history/{SNAPSHOT}/hist-month-rate-sample/aggregate_manifest.json'
EXPECTED = (513_339, 2_144_915)
WORKER = 'deployment/spark-worker'
PROBE = '''
import json, pathlib, sys, time, urllib.request
master = json.load(urllib.request.urlopen('http://spark-master:8080/json/', timeout=4))
lag = pathlib.Path(sys.argv[1])
sample = None
if lag.exists():
    lines = lag.read_bytes().splitlines()
    for line in reversed(lines):
        try:
            item = json.loads(line)
            if 'lag' in item:
                sample = item
                break
        except ValueError:
            pass
print(json.dumps({'utc_ns': time.time_ns(), 'workers': master['workers'],
                  'apps': master['activeapps'], 'lag': sample}))
'''


def show(message):
    print(message, flush=True)


def must(condition, message):
    if not condition:
        raise RuntimeError(message)


def run(args):
    kubeconfig = LAB / 'kind/kubeconfig'
    must(kubeconfig.is_file(), 'Missing kind kubeconfig. Prepare the benchmark namespace first.')
    env = {**os.environ, 'KUBECONFIG': str(kubeconfig)}
    kube = ['kubectl', '--context', 'kind-wao-platform', '-n', NS]

    def command(*parts, capture=False):
        return subprocess.run([*kube, *parts], check=True, cwd=ROOT, env=env, timeout=190,
                              stdout=subprocess.PIPE if capture else None).stdout

    def runner(*parts, capture=False):
        return command('exec', 'deployment/wao-runner', '--', *parts, capture=capture)

    def replicas(count):
        command('scale', WORKER, f'--replicas={count}')

    run_id = datetime.now(timezone.utc).strftime('class-workers-%Y%m%d-%H%M%S-') + uuid4().hex[:6]
    topic = f'wao-replay-{run_id}'
    remote = f'/workspace/replay/{run_id}'
    output = LAB / 'classroom-workers' / run_id
    output.mkdir(parents=True)
    show(f'RUN {run_id} | namespace {NS} | snapshot {SNAPSHOT} | fixed factor {args.factor}x')
    show(f'EVIDENCE {output.relative_to(ROOT)}')
    for service in ('minio', 'clickhouse', 'wao-runner'):
        command('rollout', 'status', f'deployment/{service}', '--timeout=60s')
    runner('test', '-r', HISTORY)
    jars = runner('sh', '-ec', 'test -s /workspace/bench-kafka-jars/org.apache.spark_spark-sql-kafka-0-10_2.12-3.5.7.jar; '
                  'printf "%s\\n" /workspace/bench-kafka-jars/*.jar | paste -sd, -', capture=True).decode().strip()
    command('scale', 'deployment/kafka', 'deployment/spark-master', '--replicas=1')
    for service in ('kafka', 'spark-master'):
        command('rollout', 'status', f'deployment/{service}', '--timeout=90s')

    def probe():
        value = json.loads(runner('python3', '-c', PROBE, f'{remote}/lag.jsonl', capture=True))
        pods = json.loads(command('get', 'pods', '-l', 'app.kubernetes.io/name=spark-worker', '-o', 'json', capture=True))
        live_ips = {p['status'].get('podIP') for p in pods['items']
                    if 'deletionTimestamp' not in p['metadata'] and p['status'].get('phase') == 'Running'}
        workers = [w for w in value['workers'] if w['host'] in live_ips and w['state'] == 'ALIVE']
        app = next((app for app in value['apps'] if app['name'] == topic), None)
        executor_workers = sum(w.get('coresused', 0) > 0 for w in workers) if app and len(value['apps']) == 1 else 0
        return value['utc_ns'], len(workers), executor_workers, app, value['lag']

    current = json.loads(runner('python3', '-c', PROBE, f'{remote}/lag.jsonl', capture=True))
    must(not current['apps'], 'Another Spark application is active in the benchmark namespace.')
    subprocess.run([sys.executable, 'infra/platform/kubernetes/configure.py', 'grant', '--scope', f'kube-{run_id}',
                    '--run', run_id, '--namespace', NS, '--snapshot', SNAPSHOT, '--spark-role', 'replay',
                    '--mc-image', 'wao-minio-mc:0a42b30'], check=True, cwd=ROOT, env=env, timeout=180)
    replicas(2)
    command('rollout', 'restart', 'deployment/wao-runner', WORKER)
    for deployment in ('deployment/wao-runner', WORKER):
        command('rollout', 'status', deployment, '--timeout=90s')
    command('exec', 'deployment/kafka', '--', '/bin/sh', '/platform/kafka_replay_topic.sh', topic)

    payload = (ROOT / 'infra/platform/kubernetes/replay.sh').read_bytes().replace(b'\r\n', b'\n')
    with (output / 'replay-input.sh').open('wb') as f:
        f.write(payload)
    command_line = [*kube, 'exec', '-i', 'deployment/wao-runner', '--', 'env', 'WAO_SPARK_CORES=2', 'WAO_REPLAY_SKIP_TOPN=1',
                    'WAO_MAX_OFFSETS=50000', 'WAO_TRIGGER=5 seconds', 'WAO_LAG_INTERVAL=2',
                    f'WAO_SPARK_KAFKA_JARS={jars}', 'bash', '-s', '--', SNAPSHOT, run_id, str(args.factor), HISTORY]
    events = []
    app_id = None
    show(f'PREPARING: Spark starts while the producer verifies and parses the full sample. '
         f'Waiting up to {args.startup_timeout}s for the first Kafka data.')
    with (output / 'terminal.log').open('wb') as terminal, (output / 'replay-input.sh').open('rb') as script, \
            (output / 'workers.jsonl').open('w', encoding='utf-8') as worker_log:
        process = subprocess.Popen(command_line, stdin=script, stdout=terminal, stderr=subprocess.STDOUT, cwd=ROOT, env=env)

        def record(mark, **fields):
            event = {'mark': mark, **fields}
            worker_log.write(json.dumps(event) + '\n')
            worker_log.flush()
            if mark != 'sample':
                events.append(event)

        def stage(name, count, timeout, duration):
            nonlocal app_id
            waiting_since = time.monotonic()
            deadline = waiting_since + timeout
            next_update = waiting_since + 15
            start = None
            last = None
            lag = None
            while time.monotonic() < deadline:
                must(process.poll() is None, f'Replay ended during {name}; inspect terminal.log')
                stamp, registered, executing, app, lag = probe()
                active_id = app['id'] if app else None
                record('sample', phase=name, utc_ns=stamp, registered=registered, executor_workers=executing,
                       app_id=active_id, lag=lag)
                if app_id:
                    must(active_id == app_id, 'Streaming application disappeared or restarted during the measurement.')
                observed = (registered == executing == count and lag and lag['batch_id'] >= 0 and lag['produced'] > 0
                            and 0 <= stamp - lag['utc_ns'] < 6_000_000_000)
                if observed:
                    app_id = active_id
                    if start is None:
                        start = stamp
                        # Give a full measurement window even if readiness arrives just before its deadline.
                        deadline = time.monotonic() + duration + 15
                        record('start', phase=name, workers=count, utc_ns=stamp, app_id=app_id)
                        show(f'PHASE {name} | Spark workers with executors: {count} | app {app_id}')
                    if not last or lag['utc_ns'] > last['utc_ns']:
                        if last:
                            dt = (lag['utc_ns'] - last['utc_ns']) / 1e9
                            incoming = (lag['produced'] - last['produced']) / dt
                            committed = (lag['consumed'] - last['consumed']) / dt
                            show(f'  lag {lag["lag"]:>7,} | Kafka in {incoming:>6,.0f}/s | Spark commit {committed:>6,.0f}/s')
                        else:
                            show(f'  lag {lag["lag"]:>7,} | Spark batch {lag["batch_id"]}')
                        last = lag
                    if (stamp - start) / 1e9 >= duration:
                        record('end', phase=name, workers=count, utc_ns=stamp, app_id=app_id)
                        return
                elif start is not None and (registered != count or executing != count):
                    raise RuntimeError(f'Lost the requested worker state during {name}. Inspect workers.jsonl.')
                elif start is None and time.monotonic() >= next_update:
                    produced = lag['produced'] if lag else 'unknown'
                    show(f'WAIT {name} | {time.monotonic() - waiting_since:.0f}s | '
                         f'workers registered {registered}/{count} | with executors {executing} | Kafka received {produced}')
                    next_update = time.monotonic() + 15
                time.sleep(3)
            if start is None and name == '2-initial' and lag and lag['produced'] == 0:
                raise RuntimeError('No Kafka records before the startup deadline. '
                                   'Check terminal.log for producer errors before increasing --startup-timeout.')
            raise RuntimeError(f'Timed out {"waiting for" if start is None else "measuring"} {name}. '
                               'Inspect terminal.log and workers.jsonl.')

        try:
            stage('2-initial', 2, args.startup_timeout, args.seconds)
            show('SCALE 2 -> 1 (producer unchanged)')
            replicas(1)
            stage('1-worker', 1, 80, args.seconds)
            show('SCALE 1 -> 2 (producer unchanged)')
            replicas(2)
            stage('2-restored', 2, 80, args.seconds)
            show('Waiting for producer to finish, then draining and comparing with History...')
            must(process.wait(timeout=420) == 0, 'Replay failed. Inspect terminal.log.')
        finally:
            try:
                replicas(2)
            finally:
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=12)

    for name in ('lag.jsonl', 'producer.json', 'summary.json', 'hourly-compare.json'):
        (output / name).write_bytes(runner('cat', f'{remote}/{name}', capture=True))
    load = lambda name: json.loads((output / name).read_bytes())
    receipt, summary, comparison = (load(name) for name in ('producer.json', 'summary.json', 'hourly-compare.json'))
    samples = [json.loads(line) for line in (output / 'lag.jsonl').read_bytes().splitlines()]
    samples = [sample for sample in samples if 'lag' in sample]
    rate = summary['rate']
    result = {'run_id': run_id, 'snapshot': SNAPSHOT, 'topic': topic, 'fixed_factor': args.factor, 'same_spark_app': app_id,
              'records': receipt['acked'], 'views': summary['views'], 'final_lag': samples[-1]['lag'],
              'peak_lag': rate['peak_lag'], 'producer_acked_per_s': round(rate['producer_acked_per_s'], 1),
              'drain_seconds_after_producer': round(rate['observed_drain_seconds_after_producer'], 2)
              if rate['drained_observed'] else None,
              'parity': comparison['status'], 'worker_phases': []}
    for start, end in zip(events[::2], events[1::2], strict=True):
        selected = [s for s in samples if max(start['utc_ns'], receipt['first_send_utc_ns']) <= s['sample_started_utc_ns']
                    and s['utc_ns'] <= min(end['utc_ns'], receipt['finished_utc_ns'])]
        must(len(selected) >= 2, f'Not enough samples while producer was active in {start["phase"]}. Use a slower factor.')
        first, last = selected[0], selected[-1]
        elapsed = (last['utc_ns'] - first['utc_ns']) / 1e9
        result['worker_phases'].append({'phase': start['phase'], 'workers': start['workers'], 'samples': len(selected),
                                        'measured_seconds': round(elapsed, 2), 'lag_start': first['lag'], 'lag_end': last['lag'],
                                        'lag_peak': max(s['lag'] for s in selected),
                                        'broker_records_per_s': round((last['produced'] - first['produced']) / elapsed, 1),
                                        'spark_committed_records_per_s': round((last['consumed'] - first['consumed']) / elapsed, 1)})
    (output / 'result.json').write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
    show(json.dumps(result, indent=2))
    must((result['records'], result['views']) == EXPECTED and comparison['status'] == 'MATCH'
         and result['final_lag'] == 0 and summary['duplicate_output_keys'] == summary['missing_expected_windows'] == 0,
         'Replay did not pass the final parity and completeness checks.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--factor', type=int, choices=range(15, 36), default=30, metavar='15..35')
    parser.add_argument('--seconds', type=int, choices=range(12, 31), default=20, metavar='12..30',
                        help='Minimum observation time per worker count')
    parser.add_argument('--startup-timeout', type=int, default=420, metavar='SECONDS',
                        help='Maximum wait for the first phase to become measurable (default: 420)')
    args = parser.parse_args()
    if args.startup_timeout < 60:
        parser.error('--startup-timeout must be at least 60 seconds')
    try:
        run(args)
    except (RuntimeError, subprocess.SubprocessError) as exc:
        sys.exit(f'Demo failed: {exc}')
