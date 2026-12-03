#!/usr/bin/env bash
# Push this plugin to GitHub and trigger the release build.
#
#   tools/publish.sh git@github.com:yourname/dbx-kafka-manager.git
#
# The repo must already exist and be public; this script never force-pushes and
# never touches anything outside this repository.
set -euo pipefail

repo="${1:-}"
if [ -z "$repo" ]; then
  echo "usage: tools/publish.sh <git-remote-url>" >&2
  echo "  e.g. tools/publish.sh git@github.com:yourname/dbx-kafka-manager.git" >&2
  exit 1
fi

cd "$(dirname "$0")/.."

tag="v$(python -c 'import json;print(json.load(open("manifest.json"))["version"])')"

if [ -n "$(git status --porcelain)" ]; then
  echo "工作区还有未提交的改动，先提交再发：" >&2
  git status --short >&2
  exit 1
fi

if git remote get-url origin >/dev/null 2>&1; then
  git remote set-url origin "$repo"
else
  git remote add origin "$repo"
fi

echo "==> push main"
git push -u origin main

echo "==> push tag $tag"
git push origin "$tag"

slug="$(echo "$repo" | sed -E 's#(git@github.com:|https://github.com/)##; s#\.git$##')"
echo
echo "下一步（浏览器打开，创建 Release 触发 CI 构建）："
echo "  https://github.com/$slug/releases/new?tag=$tag"
echo
echo "Release 标题随便写，正文填变更说明，点 Publish release。"
echo "CI 完成后 Release 里会出现 com.ycfm.dbx.kafka-manager-*-windows-x64.dbxp 与 .artifact.json。"
echo
echo "然后下载 .artifact.json，生成商店候选文件："
echo "  python tools/make-store-candidate.py --repo $slug --artifact ./com.ycfm.dbx.kafka-manager-*-windows-x64.artifact.json"
