# 上架到 DBX 官方商店（t8y2/dbx-store）

> **状态（2026-12-07）**：审核通过技术核验，按意见修正后重新提交 0.6.5（publisher 统一为 `guoba`、修复消费组名 XSS）。
>
> - 源码仓库：https://github.com/guoba1/dbx-kafka-manager
> - Release v0.6.5：linux-x64 / linux-arm64 / windows-x64 / darwin-x64 四个未签名包 + `release-candidates.json`
> - 上架 PR：https://github.com/t8y2/dbx-store/pull/651（标题 `Add Kafka Manager 0.6.5`）
>
> CI 在签名前会一直保持红色（`open candidate(s) awaiting DBX Store signing`），这是官方设计，不是失败。
> `darwin-arm64` 因为 macOS arm64 runner 排队太久，下个版本补。

已经准备好的材料：

| 文件 | 用途 |
| --- | --- |
| `LICENSE` | MIT，商店审核会看 |
| `.dbx-store.json` | 商店展示信息（名称/描述/标签/权限/图标），首次上架用 |
| `tools/make-store-candidate.py` | 从 CI 的 `release-candidates.json`（或单个 `.artifact.json`）生成候选文件，`id/publisher/version` 取自 `manifest.json`，sha256 与 size 取自产物，不会写错 |
| `release-candidates.json` | 生成物：附在 GitHub Release 上 |
| `store-pr/publishers/guoba.json` | 生成物：提交到 dbx-store 的发布者记录 |
| `store-pr/candidates/com.guoba.kafka-manager.json` | 生成物：提交到 dbx-store 的候选文件 |
| `.github/workflows/plugin-release.yml` | 已有：调用官方 reusable workflow，Release 时自动构建并上传 `.dbxp` + `.artifact.json` |

## 提交规范（重要）

1. **插件 ID 前缀不能用 `com.ycfm`**，统一用 `com.guoba.*`（当前：`com.guoba.kafka-manager`）。
2. **publisher 必须是 `guoba`**，与 GitHub 账号、ID 前缀一致；`manifest.json`、`publishers/guoba.json`、候选文件三处要同值（签名工作流硬校验 manifest 与 candidate 一致）。publisher 首次登记后不可静默转移，历史上同时出现 `com.guoba.*` 与 `ycfm` 两个身份被审核阻塞。
3. 提交到 `dbx-store` 的 **PR 标题与 commit message 不要带插件 ID**，写成 `Add Kafka Manager 0.6.5` 即可。
4. 改 ID / publisher 属于破坏性变更：必须递增版本、重新构建四个平台、新 Release、新候选文件，旧 PR 里的旧 candidate 与旧 publisher 记录要删掉。

## 流程（官方要求：PR 到 `t8y2/dbx-store:main`，不是 Issue）

### 1. 建源码仓库并发布候选 Release

```bash
cd dbx-kafka-manager
git init -b main
git add .
git commit -m "feat: Kafka Manager plugin for DBX"
git remote add origin git@github.com:<你的账号>/dbx-kafka-manager.git
git push -u origin main
```

> 仓库必须是 **public**（审核要读源码）。`dist/` 已在 `.gitignore` 里，不要提交 `.dbxp`。

然后在 GitHub 上创建 Tag **`v0.6.1`** 并发布 Release。`.github/workflows/plugin-release.yml` 会自动：

- 用 `dbx-plugin package .` 构建**未签名**候选包
- 上传 `com.guoba.kafka-manager-<ver>-windows-x64.dbxp` 与对应 `.artifact.json`
- 生成 `release-candidates.json`

### 2. 用真实产物的哈希刷新候选文件

CI 构建的包与本地构建的字节不同，**sha256 必须来自 Release 上的 `.artifact.json`**：

```bash
# 把 Release 里的 release-candidates.json 下载为 dist/rc.json 后
python tools/make-store-candidate.py \
  --repo <你的账号>/dbx-kafka-manager \
  --release-json dist/rc.json
```

脚本从 `manifest.json` 取 `id/publisher/version`，四个平台的 sha256/size 全部来自 CI 产物；publisher 不一致会直接导致签名失败，所以不要手改候选文件里的 `publisher`。

### 3. 向 dbx-store 提 PR

1. Fork `https://github.com/t8y2/dbx-store`
2. 把两个文件放进去（首次上架两个都要）：
   - `publishers/guoba.json`
   - `candidates/com.guoba.kafka-manager.json`
3. 向 `main` 开 **一个** PR，标题与正文参考下方模板

PR 里**不能**包含：`.dbxp` 二进制、插件源码副本、任何私钥/Token、未签名的下载地址、自己写的 `verified: true`。

### 4. 等待审核与签名

维护者会核对源码 Tag、manifest、权限、sidecar 行为、候选包 sha256/size，然后用受保护的签名工作流追加 Ed25519 签名，回写 `plugins/.json` 与 `catalog/index.json`，合并后插件才出现在商店里。签名私钥只在官方 CI 里，作者不需要（也不要）自己跑 `keygen`。

---

## PR 正文模板

```markdown
## New plugin: Kafka Manager (`com.guoba.kafka-manager`)

A Kafka console for DBX: topic tree, message viewer with JSON highlighting, consumer-group lag scoped to a topic, and pinning favourites.

- Source tag: https://github.com/<owner>/dbx-kafka-manager/tree/v0.6.1
- Release: https://github.com/<owner>/dbx-kafka-manager/releases/tag/v0.6.1
- License: MIT
- Targets: `windows-x64` (Go sidecar, cross-compiled with `dbx-plugin package .`)

### Permissions

| Permission | Why |
| --- | --- |
| `host.workbench` | Renders the Kafka console as a workbench tab |
| `host.events` | Registers the connection provider lifecycle (connect/disconnect/test) |
| `host.storage` | Remembers column widths, sidebar width and favourites |
| `host.connections:read` | Resolves the active connection so the workbench can open the right cluster |

### Notes for review

- The sidecar is Go (`backend/`), talks JSON-RPC over stdio, no shell-outs, no network calls other than the configured Kafka brokers.
- No credentials are persisted by the plugin; the broker address is cached in `DBX_PLUGIN_DATA_DIR` only to survive a workbench rebuild.
- Message fetching is read-only by default; produce/delete are explicit buttons behind confirmation.
- The package is unsigned; please sign it with the store key.
```

## 我这边还缺什么

- 你的 **GitHub 账号/仓库名**（生成文件里现在是 `OWNER` 占位）
- 推送权限：本机没有 GitHub token、没有 SSH key，`gh` 也没装，所以 `git push` 和开 PR 这两步需要你给凭据，或者你手动执行
