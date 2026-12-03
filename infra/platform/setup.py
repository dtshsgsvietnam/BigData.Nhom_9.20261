"""Create local lab credentials and run-scoped MinIO policies."""

import argparse
import hashlib
import json
from pathlib import Path
import secrets
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from storage.layout import DEFAULT_LAYOUT, policy_bundle, read_json, safe_id, validate_layout, write_json

LAB = ROOT / "data/platform-lab"
PRINCIPALS = {
    "PUBLISHER": "raw-publisher",
    "URL_ISSUER": "raw-url-issuer",
    "PROCESSOR": "history-processor",
    "REPLAY": "replay-producer",
    "REPLAY_PROCESSOR": "replay-processor",
    "LOADER": "history-loader",
    "REPLAY_LOADER": "replay-loader",
    "RECORDER": "benchmark-recorder",
}


def write_env(path, variables):
    with path.open("x", encoding="ascii", newline="\n") as stream:
        for name, value in variables.items():
            stream.write(f"{name}={value}\n")


def prepare(scope, snapshot, run):
    config = read_json(DEFAULT_LAYOUT)
    validate_layout(config, read_json(ROOT / "config/architecture.json"))
    policies = policy_bundle(config, snapshot, run, "platform-smoke")
    # Community MinIO lacks the IAM header condition. The operator-only signer
    # has the same narrow prefix and deny rules, and issues only signed
    # conditional, checksummed PUTs. Its credentials never go to upload clients.
    policies["raw-url-issuer"] = json.loads(json.dumps(policies["raw-publisher"]))
    for statement in policies["raw-url-issuer"]["Statement"]:
        if statement["Effect"] == "Allow" and "s3:PutObject" in statement["Action"]:
            del statement["Condition"]
    session = LAB / safe_id(scope)
    session.mkdir(parents=True, exist_ok=False)
    users = {}
    for key in PRINCIPALS:
        users[f"{key}_USER"] = f"wao-{key.lower().replace('_', '-')}-{secrets.token_hex(5)}"
        users[f"{key}_SECRET"] = secrets.token_hex(24)
    for principal, document in policies.items():
        write_json(session / "policies" / (principal + ".json"), document)
    write_env(session / "minio-users.env", users)
    write_env(session / ".env.spark", {"AWS_ACCESS_KEY_ID": users["PROCESSOR_USER"],
                                       "AWS_SECRET_ACCESS_KEY": users["PROCESSOR_SECRET"]})
    write_json(session / "scope.json", {"snapshot_id": snapshot, "run_id": run, "experiment_id": "platform-smoke"})
    root_env = LAB / ".env"
    if not root_env.exists():
        write_env(root_env, {"WAO_MINIO_ROOT_USER": "wao-lab-root", "WAO_MINIO_ROOT_PASSWORD": secrets.token_hex(24),
                            "WAO_CLICKHOUSE_PASSWORD": secrets.token_hex(24), "WAO_SUPERSET_SECRET_KEY": secrets.token_hex(48),
                            "WAO_SUPERSET_ADMIN_PASSWORD": secrets.token_hex(24),
                            "WAO_SUPERSET_READER_PASSWORD": secrets.token_hex(24)})
    return {"scope": scope, "snapshot_id": snapshot, "run_id": run, "env_file": str(root_env.relative_to(ROOT)),
            "spark_env_file": str((session / ".env.spark").relative_to(ROOT)),
            "policy_sha256": {p.stem: hashlib.sha256(p.read_bytes()).hexdigest()
                              for p in sorted((session / "policies").glob("*.json"))}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scope")
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    print(json.dumps(prepare(args.scope, args.snapshot, args.run_id), indent=2))
