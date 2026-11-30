"""Render scoped S3 namespaces/policies and exercise the layout on local files.

The local access model is not an IAM engine. Generated policies must be tested
on the selected S3/MinIO runtime before attaching them to real credentials.
"""

import hashlib
import json
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_LAYOUT = ROOT / "config/storage-layout.json"


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def safe_id(value):
    require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", value)
            and value not in (".", ".."), f"Invalid storage identifier: {value!r}")
    return value


def render(config, snapshot_id, run_id, experiment_id="pb006"):
    scope = {"snapshot_id": safe_id(snapshot_id), "run_id": safe_id(run_id),
             "experiment_id": safe_id(experiment_id)}
    bucket = config["bucket"]
    require(re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", bucket) is not None, "Invalid bucket name")
    prefixes = {name: template.format(**scope) for name, template in config["namespaces"].items()}
    for name, prefix in prefixes.items():
        require(prefix.endswith("/") and not prefix.startswith("/"), f"Invalid prefix: {name}")
        require(all(part not in ("", ".", "..") for part in prefix[:-1].split("/")), "Unsafe storage prefix")
        require(not any(char in prefix for char in ("*", "?", "\\", "%", ":", "{", "}")), "Unsafe storage prefix")
    values = list(prefixes.values())
    require(all(not a.startswith(b) and not b.startswith(a)
                for i, a in enumerate(values) for b in values[i + 1:]), "Storage namespaces overlap")
    return {"bucket": bucket, "scope": scope, "prefixes": prefixes,
            "uris": {name: f"s3://{bucket}/{prefix}" for name, prefix in prefixes.items()}}


def validate_layout(config, architecture):
    names = {"raw", "curated_history", "curated_replay", "aggregate_history", "aggregate_replay",
             "checkpoint_history", "checkpoint_replay", "evidence"}
    require(set(config["namespaces"]) == names, "Unexpected storage layers")
    require(config["raw_write_mode"] == "create-only-until-manifest-published", "Raw must be create-only")
    require(config["contract_version"] == architecture["contract_version"], "Contract version differs from PB-005")
    require(config["contract_status"] == architecture["contract_status"], "Contract status differs from PB-005")
    for name, template in config["namespaces"].items():
        require("{snapshot_id}" in template, f"Missing snapshot namespace: {name}")
        if name != "raw":
            require("{run_id}" in template, f"Missing run namespace: {name}")
        if name == "evidence":
            require("{experiment_id}" in template, "Missing experiment namespace")
        if name.endswith("_history") or name.endswith("_replay"):
            require(f"/{name.split('_')[-1]}/" in template, "Missing branch namespace")
    require(set(config["principals"]) == {"raw-publisher", "history-processor", "replay-producer",
            "replay-processor", "history-loader", "replay-loader", "benchmark-recorder"}, "Unexpected runtime principals")
    paths = render(config, "snapshot-check", "run-check")
    require(paths["uris"]["raw"] == architecture["raw_uri"].format(snapshot_id="snapshot-check"), "Raw differs from PB-005")
    for branch in ("history", "replay"):
        for layer, key in (("aggregate", "output_uri"), ("checkpoint", "checkpoint_uri")):
            expected = architecture["branches"][branch][key].format(snapshot_id="snapshot-check", run_id="run-check")
            require(paths["uris"][f"{layer}_{branch}"] == expected, f"{layer} differs from PB-005")
    for name, permissions in config["principals"].items():
        require(set(permissions) == {"read", "write", "delete"}, f"Unknown permission: {name}")
        for operation, granted in permissions.items():
            require(isinstance(granted, list) and set(granted) <= names, "Unknown namespace permission")
            if operation in ("write", "delete") and name != "raw-publisher":
                require("raw" not in granted, "Runtime principal can mutate raw")
        require("raw" not in permissions["delete"], "No runtime principal may delete raw")
    require(config["principals"]["raw-publisher"]["write"] == ["raw"], "Publisher must only write raw")
    for branch in ("history", "replay"):
        other = "replay" if branch == "history" else "history"
        for principal in (f"{branch}-processor", f"{branch}-loader"):
            permissions = config["principals"][principal]
            require(not any(n.endswith("_" + other) for grants in permissions.values() for n in grants), "Cross-branch access")
        require(not config["principals"][f"{branch}-loader"]["write"]
                and not config["principals"][f"{branch}-loader"]["delete"], "Loader must be storage read-only")
    require(not config["principals"]["replay-producer"]["write"], "Replay producer must not mutate snapshot")
    return paths


def policy_bundle(config, snapshot_id, run_id, experiment_id="pb006"):
    """Identity policies bound to one run; single-part raw PUT requires If-None-Match."""
    paths = render(config, snapshot_id, run_id, experiment_id)
    bucket_arn = f"arn:aws:s3:::{paths['bucket']}"
    result = {}
    for principal, permissions in config["principals"].items():
        statements = [{"Sid": "LocateBucket", "Effect": "Allow", "Action": ["s3:GetBucketLocation"], "Resource": [bucket_arn]}]
        readable = set(permissions["read"] + permissions["write"] + permissions["delete"])
        if readable:
            statements.append({"Sid": "ListScopedPrefixes", "Effect": "Allow", "Action": ["s3:ListBucket"],
                               "Resource": [bucket_arn], "Condition": {"StringLike": {
                                   "s3:prefix": [paths["prefixes"][name] + "*" for name in sorted(readable)]}}})
        for operation, action in (("read", "s3:GetObject"), ("write", "s3:PutObject"), ("delete", "s3:DeleteObject")):
            for name in permissions[operation]:
                statement = {"Effect": "Allow", "Action": [action],
                             "Resource": [bucket_arn + "/" + paths["prefixes"][name] + "*"]}
                if operation == "write" and name == "raw":
                    statement["Condition"] = {"StringEquals": {"s3:if-none-match": "*"}}
                statements.append(statement)
        statements.append({"Sid": "NeverDeleteRaw", "Effect": "Deny",
                           "Action": ["s3:DeleteObject", "s3:DeleteObjectVersion"],
                           "Resource": [bucket_arn + "/raw/*"]})
        if principal != "raw-publisher":
            statements.append({"Sid": "NeverWriteRaw", "Effect": "Deny", "Action": ["s3:PutObject"],
                               "Resource": [bucket_arn + "/raw/*"]})
        result[principal] = {"Version": "2012-10-17", "Statement": statements}
    return result


class LocalStore:
    """Scoped reference access. Raw publication freezes after manifest.json."""

    def __init__(self, root, config, snapshot_id, run_id, experiment_id="pb006"):
        self.root = Path(root).resolve()
        self.config = config
        self.paths = render(config, snapshot_id, run_id, experiment_id)

    def path(self, namespace, name):
        require(isinstance(name, str) and name and "\\" not in name and ":" not in name
                and not Path(name).is_absolute(), "Invalid object name")
        require(all(p not in ("", ".", "..") for p in name.split("/")), "Invalid object name")
        namespace_root = self.root / self.paths["bucket"] / self.paths["prefixes"][namespace]
        logical = namespace_root / name
        target = logical.resolve()
        require(target.is_relative_to(namespace_root), "Object escapes storage namespace")
        require(target == logical, "Object path traverses a symlink or junction")
        return target

    def authorize(self, principal, operation, namespace):
        if namespace not in self.config["principals"][principal][operation]:
            raise PermissionError(f"{principal}: {operation} denied on {namespace}")

    def get(self, principal, namespace, name):
        self.authorize(principal, "read", namespace)
        return self.path(namespace, name).read_bytes()

    def put(self, principal, namespace, name, content):
        self.authorize(principal, "write", namespace)
        target = self.path(namespace, name)
        if namespace == "raw":
            require(not self.path("raw", "manifest.json").exists(), "Published raw snapshot is immutable")
        target.parent.mkdir(parents=True, exist_ok=True)
        with target.open("xb" if namespace == "raw" else "wb") as stream:
            stream.write(content)
        return target

    def delete(self, principal, namespace, name):
        self.authorize(principal, "delete", namespace)
        self.path(namespace, name).unlink()


def publish_fixture(store, fixture_dir):
    fixture_dir = Path(fixture_dir)
    manifest = read_json(fixture_dir / "manifest.json")
    require(manifest["snapshot_id"] == store.paths["scope"]["snapshot_id"], "Snapshot ID mismatch")
    # Validate every source before writing; publish manifest last.
    for item in manifest["files"]:
        require(Path(item["name"]).name == item["name"] and "\\" not in item["name"], "Unsafe manifest filename")
        require(sha256(fixture_dir / item["name"]) == item["sha256"], "Raw source checksum mismatch")
    for item in manifest["files"]:
        store.put("raw-publisher", "raw", item["name"], (fixture_dir / item["name"]).read_bytes())
    store.put("raw-publisher", "raw", "manifest.json", (fixture_dir / "manifest.json").read_bytes())
    return manifest
