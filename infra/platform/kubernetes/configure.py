"""Provision scoped MinIO users and Kubernetes Secrets for one lab run at a time."""

import argparse
from base64 import b64encode
import json
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from infra.platform.setup import LAB, PRINCIPALS, prepare
from serving.load_history import env_file
from storage.layout import safe_id


def kubectl(namespace, *args, payload=None):
    subprocess.run(["kubectl", "-n", namespace, *args],
                   input=json.dumps(payload).encode("utf-8") if payload is not None else None, check=True)


def resource(kind, name, **fields):
    return {"apiVersion": "v1", "kind": kind, "metadata": {"name": name}, **fields}


def secret(namespace, name, data):
    # Use server-side apply so kubectl doesn't duplicate Secret contents as an annotation.
    encoded = {key: b64encode(value.encode("utf-8")).decode("ascii") for key, value in data.items()}
    kubectl(namespace, "apply", "--server-side", "-f", "-", payload=resource("Secret", name, data=encoded))


def shell_env(user, password):
    # setup.py generates only ASCII letters, hyphens, and hex digits for these values.
    return f"AWS_ACCESS_KEY_ID={user}\nAWS_SECRET_ACCESS_KEY={password}\nAWS_DEFAULT_REGION=us-east-1\n"


def apply_admin_job(namespace, image, files, command):
    name = f"wao-minio-admin-{uuid4().hex[:10]}"
    secret(namespace, name, files)
    job = {
        "apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name},
        "spec": {"backoffLimit": 0, "activeDeadlineSeconds": 120, "ttlSecondsAfterFinished": 300,
                 "template": {"spec": {"restartPolicy": "Never", "automountServiceAccountToken": False,
                    "containers": [{"name": "mc", "image": image, "imagePullPolicy": "IfNotPresent",
                                    "command": ["/bin/sh", "-ec", command],
                                    "envFrom": [{"secretRef": {"name": "wao-admin"}}],
                                    "volumeMounts": [{"name": "scope", "mountPath": "/scope", "readOnly": True}]}],
                    "volumes": [{"name": "scope", "secret": {"secretName": name}}]}}},
    }
    try:
        kubectl(namespace, "create", "-f", "-", payload=job)
        try:
            kubectl(namespace, "wait", "--for=condition=complete", f"job/{name}", "--timeout=130s")
        finally:
            kubectl(namespace, "logs", f"job/{name}")
    finally:
        kubectl(namespace, "delete", "secret", name, "--ignore-not-found")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("init", "grant", "revoke-publisher"))
    parser.add_argument("--namespace", default="wao")
    parser.add_argument("--scope", required=True)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--run", required=True)
    parser.add_argument("--spark-role", choices=("history", "replay"), default="history")
    parser.add_argument("--publisher", action="store_true")
    parser.add_argument("--mc-image", default="wao-minio-mc:2025-08-13")
    args = parser.parse_args()
    session = LAB / safe_id(args.scope)
    if not session.exists():
        if args.action == "revoke-publisher":
            parser.error("The scope for the existing publisher is required")
        prepare(args.scope, args.snapshot, args.run)
    scope = json.loads((session / "scope.json").read_text())
    if (scope["snapshot_id"], scope["run_id"]) != (args.snapshot, args.run):
        parser.error("Use a new scope for a different snapshot or run")

    namespace = args.namespace
    admin = env_file(LAB / ".env")
    users = env_file(session / "minio-users.env")
    credentials = lambda role: (users[f"{role}_USER"], users[f"{role}_SECRET"])
    setup_mc = 'mc alias set wao http://minio:9000 "$WAO_MINIO_ROOT_USER" "$WAO_MINIO_ROOT_PASSWORD" >/dev/null\n'
    if args.action == "init":
        kubectl(namespace, "apply", "-f", "-", payload=resource("Namespace", namespace))
        secret(namespace, "wao-admin", admin)
        secret(namespace, "wao-serving", {"connection.env": "".join(f"{k}={v}\n" for k, v in admin.items()
                                                                    if "MINIO" not in k)})
    if args.action == "revoke-publisher":
        apply_admin_job(namespace, args.mc_image, {"publisher": credentials("URL_ISSUER")[0]},
                        setup_mc + 'mc admin user disable wao "$(cat /scope/publisher)"')
        return
    if args.action == "grant":
        roles = ("PROCESSOR", "REPLAY", "REPLAY_PROCESSOR", "REPLAY_LOADER")
        if args.publisher:
            roles += ("URL_ISSUER",)
        files = {}
        commands = [setup_mc, "mc mb --ignore-existing wao/wao"]
        for role in roles:
            principal = PRINCIPALS[role]
            user, password = credentials(role)
            files[f"{principal}.json"] = (session / "policies" / f"{principal}.json").read_text()
            files[f"{principal}.user"] = user
            files[f"{principal}.password"] = password
            commands.extend((
                f'policy="wao-{principal}-{user.rsplit("-", 1)[1]}"',
                f'mc admin policy create wao "$policy" /scope/{principal}.json',
                f'user="$(cat /scope/{principal}.user)"',
                f'mc admin user add wao "$user" "$(cat /scope/{principal}.password)" >/dev/null',
                'mc admin policy attach wao "$policy" --user "$user"',
            ))
        apply_admin_job(namespace, args.mc_image, files, "\n".join(commands))

    user, password = credentials("PROCESSOR" if args.spark_role == "history" else "REPLAY_PROCESSOR")
    secret(namespace, "wao-spark-access", {"AWS_ACCESS_KEY_ID": user, "AWS_SECRET_ACCESS_KEY": password,
                                           "AWS_DEFAULT_REGION": "us-east-1"})
    secret(namespace, "wao-run-access", {"producer.env": shell_env(*credentials("REPLAY")),
                                         "loader.env": shell_env(*credentials("REPLAY_LOADER"))})


if __name__ == "__main__":
    main()
