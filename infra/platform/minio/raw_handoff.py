"""Publish a finalized DATA manifest to lab MinIO with signed create-only PUTs."""

import argparse
import base64
from contextlib import closing
import hashlib
from http.client import HTTPConnection, HTTPException
import json
from pathlib import Path
import re
from urllib.parse import parse_qs, urlsplit

import boto3
from botocore.config import Config

ENDPOINT = "http://127.0.0.1:19000"
BUCKET = "wao"


def require(value, message):
    if not value:
        raise ValueError(message)


def file_hash(stream):
    digest = hashlib.sha256()
    for part in iter(lambda: stream.read(1024 * 1024), b""):
        digest.update(part)
    return digest.hexdigest()


def load_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def client(session, role):
    values = dict(line.split("=", 1) for line in (session / "minio-users.env").read_text().splitlines())
    return boto3.client("s3", endpoint_url=ENDPOINT, region_name="us-east-1",
                        aws_access_key_id=values[f"{role}_USER"], aws_secret_access_key=values[f"{role}_SECRET"],
                        config=Config(signature_version="s3v4", retries={"total_max_attempts": 2},
                                      s3={"addressing_style": "path"}))


def snapshot_prefix(session):
    snapshot = load_json(session / "scope.json")["snapshot_id"]
    require(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", snapshot), "Invalid scope snapshot")
    return snapshot, f"raw/snapshots/{snapshot}/"


def manifest_files(manifest, snapshot):
    require(manifest["snapshot_id"] == snapshot, "Manifest snapshot differs from scoped credentials")
    require(manifest["files"], "No files in snapshot")
    names = set()
    for item in manifest["files"]:
        name = item["name"]
        require(re.fullmatch(r"pageviews-\d{8}-\d{6}(\.gz)?", name) and name not in names, "Invalid/duplicate raw filename")
        require(re.fullmatch(r"[0-9a-f]{64}", item["sha256"]), "Invalid checksum")
        require(type(item["size_bytes"]) is int and item["size_bytes"] > 0, "Invalid file size")
        require(item.get("status") == "present", "Raw manifest contains a missing/incomplete file")
        names.add(name)
    return manifest["files"]


def signed_put(issuer, key, digest):
    checksum = base64.b64encode(bytes.fromhex(digest)).decode("ascii")
    url = issuer.generate_presigned_url(
        "put_object", Params={"Bucket": BUCKET, "Key": key, "IfNoneMatch": "*", "ChecksumSHA256": checksum},
        ExpiresIn=120,
    )
    target = urlsplit(url)
    signed_headers = set(parse_qs(target.query)["X-Amz-SignedHeaders"][0].split(";"))
    require({"if-none-match", "x-amz-checksum-sha256"} <= signed_headers, "Upload conditions were not signed")
    require(f"{target.scheme}://{target.netloc}" == ENDPOINT, "Unexpected signed upload endpoint")
    return target, {"If-None-Match": "*", "x-amz-checksum-sha256": checksum}


def put(target, headers, stream, size):
    with closing(HTTPConnection(target.hostname, target.port, timeout=120)) as conn:
        conn.request("PUT", target.path + "?" + target.query, body=stream,
                     headers={**headers, "Content-Length": str(size)})
        response = conn.getresponse()
        response.read()
        return response.status


def verify_existing(issuer, key, digest):
    try:
        obj = issuer.get_object(Bucket=BUCKET, Key=key)
    except issuer.exceptions.NoSuchKey:
        return False
    with closing(obj["Body"]) as stream:
        require(file_hash(stream) == digest, f"Existing object differs from manifest: {key}")
    return True


def publish(session, path, verify_guard=False):
    snapshot, prefix = snapshot_prefix(session)
    files = manifest_files(load_json(path), snapshot)
    manifest_digest = hashlib.sha256(path.read_bytes()).hexdigest()
    entries = [(path.parent / item["name"], item["sha256"], item["size_bytes"]) for item in files]
    for file, digest, size in entries:
        with file.open("rb") as stream:
            require(file.stat().st_size == size and file_hash(stream) == digest, f"Input file differs from manifest: {file.name}")

    issuer = client(session, "URL_ISSUER")
    # Fail before uploading new objects if a different manifest already binds the snapshot.
    manifest_exists = verify_existing(issuer, prefix + "manifest.json", manifest_digest)
    observed = {}
    statuses = {}
    verified = []
    for file, digest, size in entries + [(path, manifest_digest, path.stat().st_size)]:
        name = "manifest.json" if file == path else file.name
        key = prefix + name
        if not verify_guard and (manifest_exists if file == path else verify_existing(issuer, key, digest)):
            verified.append(name)
            continue
        target, headers = signed_put(issuer, key, digest)
        if verify_guard and not observed:
            with file.open("rb") as stream:
                missing = put(target, {k: v for k, v in headers.items() if k != "If-None-Match"}, stream, size)
            require(missing in (400, 403), f"MinIO did not reject missing If-None-Match: HTTP {missing}")
            with file.open("rb") as stream:
                modified = put(target, {**headers, "If-None-Match": "different"}, stream, size)
            require(modified == 403, f"MinIO did not reject modified If-None-Match: HTTP {modified}")
            with file.open("rb") as stream:
                missing_checksum = put(target, {"If-None-Match": "*"}, stream, size)
            require(missing_checksum in (400, 403), f"MinIO did not reject missing checksum: HTTP {missing_checksum}")
            observed.update({"missing_condition": missing, "modified_condition": modified, "missing_checksum": missing_checksum})
        try:
            with file.open("rb") as stream:
                status = put(target, headers, stream, size)
        except (OSError, HTTPException):
            # A backend can reject a conditional request before reading its body.
            # Confirm the exact object before treating a broken upload as complete.
            if not verify_existing(issuer, key, digest):
                raise
            verified.append(name)
            continue
        require(status in (200, 412), f"Conditional upload failed for {name}: HTTP {status}")
        if status == 412:
            require(verify_existing(issuer, key, digest), f"Conditional rejection without a verified object: {name}")
        if verify_guard and "duplicate" not in observed:
            with file.open("rb") as stream:
                observed["duplicate"] = put(target, headers, stream, size)
            require(observed["duplicate"] == 412, "Backend accepted duplicate conditional upload")
        statuses[name] = status
    return {"status": "PASS", "manifest_uri": f"s3://{BUCKET}/{prefix}manifest.json",
            "manifest_sha256": manifest_digest, "guards": observed, "put_statuses": statuses,
            "verified_existing": verified}


def fetch(session, output, role):
    snapshot, prefix = snapshot_prefix(session)
    reader = client(session, role)
    with closing(reader.get_object(Bucket=BUCKET, Key=prefix + "manifest.json")["Body"]) as stream:
        payload = stream.read()
    files = manifest_files(json.loads(payload), snapshot)
    output.mkdir(parents=True, exist_ok=False)
    for item in files:
        path = output / item["name"]
        with closing(reader.get_object(Bucket=BUCKET, Key=prefix + item["name"])["Body"]) as response:
            with path.open("xb") as target:
                for chunk in iter(lambda: response.read(1024 * 1024), b""):
                    target.write(chunk)
        with path.open("rb") as stream:
            require(path.stat().st_size == item["size_bytes"] and file_hash(stream) == item["sha256"],
                    f"Downloaded file differs from manifest: {item['name']}")
    (output / "manifest.json").write_bytes(payload)
    return {"status": "PASS", "reader": role, "files": len(files), "manifest_sha256": hashlib.sha256(payload).hexdigest()}


def verify_revocation(session):
    _, prefix = snapshot_prefix(session)
    target, headers = signed_put(client(session, "URL_ISSUER"), prefix + "revocation-probe",
                                 hashlib.sha256(b"").hexdigest())
    status = put(target, headers, b"", 0)
    require(status == 403, "URL issuer is still able to write")
    return {"status": "PASS", "revoked_write": status}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    uploader = commands.add_parser("publish")
    uploader.add_argument("manifest", type=Path)
    uploader.add_argument("--verify-guard", action="store_true")
    downloader = commands.add_parser("fetch")
    downloader.add_argument("output", type=Path)
    downloader.add_argument("--role", choices=("PROCESSOR", "REPLAY"), default="PROCESSOR")
    commands.add_parser("verify-revocation")
    args = parser.parse_args()
    if args.command == "publish":
        result = publish(args.session, args.manifest, args.verify_guard)
    elif args.command == "fetch":
        result = fetch(args.session, args.output, args.role)
    else:
        result = verify_revocation(args.session)
    print(json.dumps(result, indent=2))
