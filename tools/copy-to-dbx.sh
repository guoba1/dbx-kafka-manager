#!/usr/bin/env bash
# Copy the newest built windows package into the DBX install folder.
#
# Project convention: every version bump ships a copy to D:\application\DBX so
# the installer sitting next to dbx.exe is always the one to install.
#
# Usage:
#   tools/copy-to-dbx.sh
#   DBX_PLUGIN_DIR=/some/other/dir tools/copy-to-dbx.sh
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DEST="${DBX_PLUGIN_DIR:-D:/application/DBX}"

shopt -s nullglob
packages=("$ROOT"/dist/com.guoba.kafka-manager-*-windows-x64.dbxp)
if [ ${#packages[@]} -eq 0 ]; then
  echo "没有找到安装包：$ROOT/dist" >&2
  exit 1
fi

# Newest by mtime: after a bump, older versions are still in dist/.
latest="$(ls -1t "${packages[@]}" | head -1)"
mkdir -p "$DEST"
cp "$latest" "$DEST/"

echo "copied: $(basename "$latest")"
echo "    to: $DEST"
