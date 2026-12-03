"""Exercise actual MinIO policy enforcement, publisher revocation and restart."""

import argparse
import json
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def smoke(session, endpoint, phase, admin_env=None):
    session = Path(session)
    scope = json.loads((session / "scope.json").read_text(encoding="utf-8"))
    credentials = dict(line.split("=", 1) for line in (session / "minio-users.env").read_text().splitlines())
    def client(role):
        if role == "LAB_SEED":
            admin = dict(line.split("=", 1) for line in Path(admin_env).read_text().splitlines())
            user, secret = admin["WAO_MINIO_ROOT_USER"], admin["WAO_MINIO_ROOT_PASSWORD"]
        else:
            user, secret = credentials[f"{role}_USER"], credentials[f"{role}_SECRET"]
        return boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1",
                            aws_access_key_id=user, aws_secret_access_key=secret,
                            config=Config(signature_version="s3v4", retries={"max_attempts": 0},
                                          s3={"addressing_style": "path"}))

    def rejected(action, codes):
        try:
            action()
        except ClientError as error:
            code = error.response["ResponseMetadata"]["HTTPStatusCode"]
            if code in codes:
                return code
            raise
        raise ValueError("MinIO accepted an operation expected to fail")

    snapshot, run = scope["snapshot_id"], scope["run_id"]
    raw = f"raw/snapshots/{snapshot}/probe.txt"
    checkpoint = f"checkpoints/history/{snapshot}/{run}/probe.txt"
    cross = f"checkpoints/replay/{snapshot}/{run}/probe.txt"
    # The lab-only admin seed exercises server preconditions without granting
    # raw write permissions when the IAM condition key is unsupported by MinIO.
    publisher = client("LAB_SEED" if admin_env else "PUBLISHER")
    processor, replay = (client(role) for role in ("PROCESSOR", "REPLAY"))
    if phase == "initial":
        def publish():
            return publisher.put_object(Bucket="wao", Key=raw, Body=b"platform smoke\n", IfNoneMatch="*")
        result = {}
        if not admin_env:
            result["unconditional_raw"] = rejected(lambda: publisher.put_object(Bucket="wao", Key=raw, Body=b"bad"), {403})
            result["raw_delete"] = rejected(lambda: publisher.delete_object(Bucket="wao", Key=raw), {403})
        publish()
        duplicate = rejected(publish, {412})
        processor.put_object(Bucket="wao", Key=checkpoint, Body=b"checkpoint")
        return {**result, "publisher_scope": "lab-admin-seed" if admin_env else "scoped-publisher",
                "duplicate_raw": duplicate,
                "cross_branch": rejected(lambda: processor.put_object(Bucket="wao", Key=cross, Body=b"bad"), {403}),
                "raw_delete_by_processor": rejected(lambda: processor.delete_object(Bucket="wao", Key=raw), {403}),
                "replay_write": rejected(lambda: replay.put_object(Bucket="wao", Key=raw, Body=b"bad"), {403}),
                "raw_uri": "s3a://wao/" + raw}
    result = {}
    if not admin_env:
        result["revoked_publisher"] = rejected(lambda: publisher.put_object(
            Bucket="wao", Key=raw + ".extra", Body=b"bad", IfNoneMatch="*"), {403})
    for reader in (processor, replay):
        assert reader.get_object(Bucket="wao", Key=raw)["Body"].read() == b"platform smoke\n"
    assert processor.get_object(Bucket="wao", Key=checkpoint)["Body"].read() == b"checkpoint"
    return {**result, "raw_readback": "PASS", "checkpoint_readback": "PASS",
            "raw_uri": "s3a://wao/" + raw}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session", type=Path)
    parser.add_argument("--phase", choices=["initial", "after-restart"], required=True)
    parser.add_argument("--endpoint", default="http://127.0.0.1:19000")
    parser.add_argument("--lab-admin-seed", type=Path, help="Generated lab .env, for the synthetic probe only")
    args = parser.parse_args()
    if args.lab_admin_seed and args.endpoint != "http://127.0.0.1:19000":
        parser.error("Lab admin seed is restricted to the local MinIO endpoint")
    print(json.dumps(smoke(args.session, args.endpoint, args.phase, args.lab_admin_seed), indent=2))
