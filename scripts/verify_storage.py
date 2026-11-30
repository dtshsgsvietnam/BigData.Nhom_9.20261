"""PB-105 local layout/permissions proof and scoped policy generation."""

import argparse
import hashlib
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from storage.layout import (DEFAULT_LAYOUT, LocalStore, policy_bundle, publish_fixture,
                            read_json, require, sha256, validate_layout, write_json)


def verify(workspace, config_path=DEFAULT_LAYOUT):
    config = read_json(config_path)
    architecture = read_json(ROOT / "config/architecture.json")
    validate_layout(config, architecture)
    workspace = Path(workspace)
    workspace.mkdir(parents=True, exist_ok=False)
    snapshot_id, run_id = architecture["snapshot_id"], workspace.name
    store = LocalStore(workspace / "objects", config, snapshot_id, run_id)
    manifest = publish_fixture(store, ROOT / architecture["fixture_dir"])
    denied = []

    def must_deny(label, operation):
        try:
            operation()
        except (PermissionError, ValueError, FileExistsError):
            denied.append(label)
        else:
            raise ValueError(f"Expected refusal: {label}")

    for item in manifest["files"]:
        expected = item["sha256"]
        for principal in ("history-processor", "replay-producer"):
            require(hashlib.sha256(store.get(principal, "raw", item["name"])).hexdigest() == expected,
                    "Branches did not read the same raw bytes")
    for branch in ("history", "replay"):
        principal = branch + "-processor"
        for layer in ("curated", "aggregate", "checkpoint"):
            store.put(principal, f"{layer}_{branch}", "sample.json", b'{"views":45}\n')
        other = "replay" if branch == "history" else "history"
        must_deny(f"{branch} cannot write {other}", lambda p=principal, o=other:
                  store.put(p, f"aggregate_{o}", "sample.json", b"wrong"))
        require(store.get(branch + "-loader", f"aggregate_{branch}", "sample.json") == b'{"views":45}\n', "Loader read failed")
        must_deny(f"{branch} loader cannot mutate output", lambda b=branch:
                  store.put(b + "-loader", f"aggregate_{b}", "sample.json", b"wrong"))
    must_deny("published raw overwrite", lambda: store.put("raw-publisher", "raw", manifest["files"][0]["name"], b"wrong"))
    must_deny("published raw append", lambda: store.put("raw-publisher", "raw", "extra", b"wrong"))
    must_deny("raw delete", lambda: store.delete("raw-publisher", "raw", manifest["files"][0]["name"]))
    must_deny("replay producer raw write", lambda: store.put("replay-producer", "raw", "extra", b"wrong"))
    for item in manifest["files"]:
        require(sha256(store.path("raw", item["name"])) == item["sha256"], "Raw bytes changed")
    for principal, policy in policy_bundle(config, snapshot_id, run_id).items():
        write_json(workspace / "policies" / (principal + ".json"), policy)
    result = {"status": "PASS", "scope": "local reference access model; S3/MinIO IAM not deployed or tested",
              "layout_version": config["layout_version"], "contract_status": config["contract_status"],
              "snapshot_id": snapshot_id, "run_id": run_id, "config_sha256": sha256(config_path),
              "paths": store.paths["uris"], "denied_operations": denied,
              "raw_sha256_verified": True, "policies_generated": len(config["principals"]),
              "architecture_config_sha256": sha256(ROOT / "config/architecture.json"),
              "source_sha256": {name: sha256(ROOT / name) for name in ("storage/layout.py", "scripts/verify_storage.py")},
              "policy_sha256": {path.name: sha256(path) for path in sorted((workspace / "policies").glob("*.json"))}}
    write_json(workspace / "result.json", result)
    return result


if __name__ == "__main__":
    import json
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--config", type=Path, default=DEFAULT_LAYOUT)
    args = parser.parse_args()
    try:
        print(json.dumps(verify(args.workspace, args.config), ensure_ascii=False, indent=2))
    except (ValueError, OSError, KeyError) as error:
        parser.exit(1, f"FAIL: {error}\n")
