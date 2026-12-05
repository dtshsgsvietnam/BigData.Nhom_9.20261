"""Record timed CPU/RAM samples during a benchmark using the cluster Metrics API."""

import argparse
import json
import subprocess
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace", default="wao")
    parser.add_argument("--interval", type=float, default=5)
    parser.add_argument("--samples", type=int, help="Stop after this many samples")
    args = parser.parse_args()
    if args.interval <= 0 or (args.samples is not None and args.samples < 1):
        parser.error("Interval and sample count must be positive")

    sample = 0
    try:
        while args.samples is None or sample < args.samples:
            kubectl = ["kubectl", "-n", args.namespace, "--request-timeout=4s", "top", "pods",
                       "-l", "app.kubernetes.io/part-of=wao", "--no-headers"]
            result = subprocess.run(kubectl, capture_output=True, text=True)
            rows = []
            if result.returncode == 0:
                for line in result.stdout.splitlines():
                    name, cpu, memory = line.split()
                    rows.append({"pod": name, "cpu": cpu, "memory": memory})
            print(json.dumps({"utc_ns": time.time_ns(), "namespace": args.namespace, "pods": rows,
                              "error": result.stderr.strip() if result.returncode else None}), flush=True)
            sample += 1
            if args.samples is None or sample < args.samples:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
