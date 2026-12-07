#!/usr/bin/env python3
"""Bump the plugin version and keep every display name in sync.

Usage:
    python tools/bump-version.py 0.6.7

Why this exists: DBX shows contributions[].label in the "new connection" picker
and manifest.name in the plugin list. Two builds of the same plugin are
otherwise indistinguishable, so the visible name carries the version:

    kafka-Manager-<version>

Touches:
    manifest.json      version, name, contribution labels, zh-CN localization
    backend/main.go    pluginVersion (must match manifest or the sidecar is
                       rejected with "Sidecar identity ... does not match")
"""
import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent


def main() -> int:
    if len(sys.argv) != 2 or not re.fullmatch(r"\d+\.\d+\.\d+", sys.argv[1]):
        print("usage: python tools/bump-version.py <major.minor.patch>", file=sys.stderr)
        return 2

    version = sys.argv[1]
    display = f"kafka-Manager-{version}"

    path = ROOT / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["version"] = version
    manifest["name"] = display

    # Only the entry points that represent the plugin itself carry the version.
    # Context-menu items and the two import workbenches keep functional names,
    # otherwise the right-click menu would read "kafka-Manager-0.6.9".
    plugin_id = manifest["id"]
    versioned_ids = {f"{plugin_id}.workbench"}

    def carries_version(contribution: dict) -> bool:
        return contribution.get("type") == "connection-provider" or contribution.get("id") in versioned_ids

    for contribution in manifest.get("contributions", []):
        if "label" in contribution and carries_version(contribution):
            contribution["label"] = display

    localizations = manifest.get("localizations") or {}
    for entry in localizations.values():
        if "name" in entry:
            entry["name"] = display
        for contribution_id, contribution in (entry.get("contributions") or {}).items():
            if "label" in contribution and contribution_id in versioned_ids | {f"{plugin_id}.connection"}:
                contribution["label"] = display

    path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    backend = ROOT / "backend" / "main.go"
    source = backend.read_text(encoding="utf-8")
    updated, count = re.subn(r'pluginVersion = "\d+\.\d+\.\d+"', f'pluginVersion = "{version}"', source)
    if count != 1:
        print(f"expected exactly one pluginVersion in backend/main.go, found {count}", file=sys.stderr)
        return 1
    backend.write_text(updated, encoding="utf-8")

    print(f"version : {version}")
    print(f"display : {display}")
    print("updated : manifest.json (name + every label + zh-CN), backend/main.go")
    return 0


if __name__ == "__main__":
    sys.exit(main())
