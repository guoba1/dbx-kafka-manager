#!/usr/bin/env python3
"""Generate the DBX Store submission files from a packaged release artifact.

Usage:
    python tools/make-store-candidate.py --repo OWNER/dbx-kafka-manager \
        --artifact dist/com.ycfm.dbx.kafka-manager-0.6.1-windows-x64.artifact.json

Writes:
    release-candidates.json                     (attach to the GitHub Release)
    store-pr/publishers/<publisher>.json        (first submission only)
    store-pr/candidates/<plugin-id>.json        (the catalog PR body file)

The sha256/size always come from the artifact metadata, so they match the asset
that was actually uploaded. If the release assets were rebuilt by CI, download
the published .artifact.json first and point --artifact at it.
"""
import argparse
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo", required=True, help="OWNER/REPO of the plugin repository")
    parser.add_argument("--artifact", required=True, help="path to the packaged .artifact.json")
    parser.add_argument("--tag", default=None, help="release tag, defaults to v<version>")
    parser.add_argument("--license", default="MIT")
    args = parser.parse_args()

    manifest = json.loads((ROOT / "manifest.json").read_text(encoding="utf-8"))
    artifact = json.loads(pathlib.Path(args.artifact).read_text(encoding="utf-8"))
    store = json.loads((ROOT / ".dbx-store.json").read_text(encoding="utf-8"))

    version = manifest["version"]
    tag = args.tag or f"v{version}"
    plugin_id = manifest["id"]
    publisher = manifest["publisher"]
    base = f"https://github.com/{args.repo}"
    raw = f"https://raw.githubusercontent.com/{args.repo}/{tag}"
    target = artifact["target"]
    file_name = f"{plugin_id}-{version}-{target}.dbxp"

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
                "target": target,
                "url": f"{base}/releases/download/{tag}/{file_name}",
                "sha256": artifact["sha256"],
                "size": artifact["size"],
            }
        ],
    }

    (ROOT / "release-candidates.json").write_text(
        json.dumps(candidate, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )

    pr_dir = ROOT / "store-pr"
    (pr_dir / "publishers").mkdir(parents=True, exist_ok=True)
    (pr_dir / "candidates").mkdir(parents=True, exist_ok=True)

    publisher_record = {
        "id": publisher,
        "name": publisher,
        "status": "unverified",
    }
    (pr_dir / "publishers" / f"{publisher}.json").write_text(
        json.dumps(publisher_record, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    (pr_dir / "candidates" / f"{plugin_id}.json").write_text(
        json.dumps(candidate, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )

    # Keep .dbx-store.json in sync with the repository URL the user passed.
    if "OWNER" in store.get("source", ""):
        store["source"] = base
        store["homepage"] = base
        (ROOT / ".dbx-store.json").write_text(
            json.dumps(store, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )

    print(f"plugin   : {plugin_id} {version} ({target})")
    print(f"sha256   : {artifact['sha256']}")
    print(f"size     : {artifact['size']}")
    print(f"release  : {base}/releases/tag/{tag}")
    print("wrote    : release-candidates.json, store-pr/publishers/, store-pr/candidates/")
    return 0


if __name__ == "__main__":
    sys.exit(main())
