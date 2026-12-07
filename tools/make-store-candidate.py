#!/usr/bin/env python3
"""Generate the DBX Store submission files from a release artifact.

Usage (CI release, all targets):
    python tools/make-store-candidate.py --repo guoba1/dbx-kafka-manager \
        --release-json dist/rc.json

Usage (single local build):
    python tools/make-store-candidate.py --repo OWNER/dbx-kafka-manager \
        --artifact dist/com.guoba.kafka-manager-0.6.5-windows-x64.artifact.json

Writes:
    release-candidates.json                     (attach to the GitHub Release)
    store-pr/publishers/<publisher>.json        (first submission only)
    store-pr/candidates/<plugin-id>.json        (the catalog PR body file)

id / publisher / version always come from manifest.json and the sha256 / size
from the artifact metadata, so the candidate cannot drift from the packages that
were actually uploaded. Publisher is taken from the manifest: DBX Store hard
checks manifest.publisher == candidate.publisher when signing.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent


def load_targets(artifact_path: str | None, release_path: str | None) -> list[dict]:
    """Return [{target, file, sha256, size}] from either input shape."""
    if release_path:
        data = json.loads(pathlib.Path(release_path).read_text(encoding="utf-8"))
        artifacts = data.get("artifacts") or []
        if not artifacts:
            raise SystemExit(f"{release_path} contains no artifacts")
        return [
            {
                "target": item["target"],
                "file": item.get("url") or item.get("name"),
                "sha256": item["sha256"],
                "size": item["size"],
            }
            for item in artifacts
        ]

    item = json.loads(pathlib.Path(artifact_path).read_text(encoding="utf-8"))
    return [{
        "target": item["target"],
        "file": item.get("url") or item.get("name"),
        "sha256": item["sha256"],
        "size": item["size"],
    }]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo", required=True, help="OWNER/REPO of the plugin repository")
    parser.add_argument("--artifact", help="path to one packaged .artifact.json")
    parser.add_argument("--release-json", help="path to the CI release-candidates.json (all targets)")
    parser.add_argument("--tag", default=None, help="release tag, defaults to v<version>")
    parser.add_argument("--license", default="MIT")
    args = parser.parse_args()

    if not args.artifact and not args.release_json:
        parser.error("one of --artifact / --release-json is required")

    manifest = json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))
    store = json.loads((ROOT / ".dbx-store.json").read_text(encoding="utf-8"))
    targets = load_targets(args.artifact, args.release_json)

    version = manifest["version"]
    tag = args.tag or f"v{version}"
    plugin_id = manifest["id"]
    publisher = manifest["publisher"]
    base = f"https://github.com/{args.repo}"
    raw = f"https://raw.githubusercontent.com/{args.repo}/{tag}"

    candidate = {
        "schemaVersion": 1,
        "id": plugin_id,
        "publisher": publisher,
        "version": version,
        "name": store.get("name", manifest["name"]),
        "description": store.get("description", manifest.get("description", "")),
        "icon": f"{raw}/{store.get('icon', 'assets/plugin.svg')}",
        "tags": store.get("tags", []),
        "permissions": manifest.get("permissions", []),
        "source": f"{base}/tree/{tag}",
        "homepage": store.get("homepage", base),
        "license": args.license,
        "releaseNotes": store.get("releaseNotes", ""),
        "localizations": store.get("localizations", {}),
        "targets": [
            {
                "target": item["target"],
                "url": f"{base}/releases/download/{tag}/{item['file']}",
                "sha256": item["sha256"],
                "size": item["size"],
            }
            for item in sorted(targets, key=lambda x: x["target"])
        ],
    }

    (ROOT / "release-candidates.json").write_text(
        json.dumps(candidate, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )

    pr_dir = ROOT / "store-pr"
    pub_dir = pr_dir / "publishers"
    cand_dir = pr_dir / "candidates"
    pub_dir.mkdir(parents=True, exist_ok=True)
    cand_dir.mkdir(parents=True, exist_ok=True)

    # A publisher identity is registered once and cannot be transferred, so drop
    # any other publisher file left over from an earlier submission.
    for stale in pub_dir.glob("*.json"):
        if stale.stem != publisher:
            stale.unlink()
            print(f"removed stale publisher record: {stale.name}")

    publisher_record = {"id": publisher, "name": publisher, "status": "unverified"}
    (pub_dir / f"{publisher}.json").write_text(
        json.dumps(publisher_record, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )

    for stale in cand_dir.glob("*.json"):
        if stale.stem != plugin_id:
            stale.unlink()
            print(f"removed stale candidate: {stale.name}")

    (cand_dir / f"{plugin_id}.json").write_text(
        json.dumps(candidate, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )

    # Keep .dbx-store.json in sync with the repository URL the user passed.
    if "OWNER" in store.get("source", ""):
        store["source"] = base
        store["homepage"] = base
        (ROOT / ".dbx-store.json").write_text(
            json.dumps(store, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )

    print(f"plugin    : {plugin_id} {version}")
    print(f"publisher : {publisher}")
    print(f"release   : {base}/releases/tag/{tag}")
    for item in candidate["targets"]:
        print(f"  {item['target']:12} {item['size']:>9}  {item['sha256'][:16]}…")
    print("wrote     : release-candidates.json, store-pr/publishers/, store-pr/candidates/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
