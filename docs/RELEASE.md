# 发版与上架手册

> 目的：把「改完代码 → 发版 → 更新商店」的完整流程写死在这里，换机器或换会话也能照着做完。

## 0. 环境准备

| 依赖 | 版本 | 说明 |
| --- | --- | --- |
| Go | **1.26+** | `franz-go v1.22.3` 要求 `go >= 1.26.0`，低版本会在 CI 报 `go.mod requires go >= 1.26.0` |
| Node | 22+ | 运行 `@dbx-app/plugin-cli` |
| DBX Plugin CLI | 0.1.10 | `npm i -g @dbx-app/plugin-cli@0.1.10` |
| Git | 任意 | 需要 GitHub 凭据（本机用 Git Credential Manager） |

## 0.5 命名规则（踩过的坑，审核严格校验）

- **插件 ID 前缀不能用 `com.ycfm`**，商店要求用 `com.guoba.*`
- 当前：`com.guoba.kafka-manager`（连接提供者 `.connection`、工作台 `.workbench`）
- **publisher 必须是 `guoba`**，与 GitHub 账号 `@guoba1`、ID 前缀三者一致。
  - 三处必须同时是 `guoba`：`manifest.json` 的 `"publisher"`、`store-pr/publishers/guoba.json`、候选文件的 `publisher`
  - 签名工作流会硬校验 `manifest.publisher == candidate.publisher`，不一致直接拒
  - publisher 身份首次登记后**不可静默转移**，不要出现两个身份（历史坑：曾用 `ycfm` 同时配 `com.guoba.*`，被审核阻塞）
- **PR 标题和 commit message 不要带插件 ID**，写 `Add Kafka Manager 0.6.5`
- 改 ID 或 publisher = 破坏性变更：递增版本 → 重新构建四个平台 → 新 Release → 新候选文件，并删掉旧 candidate

## 0.6 前端安全红线

workbench 的 CSP 是 `script-src 'unsafe-inline'`，`connect-src 'none'` 只挡网络外传、**不挡 RPC**。因此任何进入 `innerHTML` 的字符串（topic 之外的消费组名、headers、消息体）都必须当不可信输入处理：

- `openModal(title, ...)` 内部已统一 `esc(title)`，调用方传纯文本即可，不要自己拼 HTML
- 列表里的行数据**不要写进 `data-*` 再回读**：属性会实体解码，等价于原文回灌。用 `data-index` + 数组下标取回（如 `group-lag`）
- 消息体、key、header 一律走 `esc()`；`setHeader()` 只有显式传 `titleHtml` 时才注入 HTML

## 0.64 DBX 菜单入口（context-menu）

DBX 允许插件声明 `context-menu`，但只能在 **Sidebar Tree 的连接 / table / routine 右键菜单** 里加项：

```json
{ "type": "context-menu", "id": "...menu.import-offset", "label": "导入 kafka offset",
  "menu": "connection",
  "action": { "type": "open-workbench", "workbench": "...import.offset" } }
```

两个限制决定了实现方式：

1. `action` 只能 `{type:"open-workbench", workbench}`，**不能带参数**（schema `additionalProperties:false`）。
2. workbench 贡献点只是元数据，所有 workbench 共用 `entrypoints.ui.entry`。

所以「导入 kafka-manager」和「导入 kafka offset」各注册一个 workbench id（`...import.manager` / `...import.offset`），UI 在 boot 时读 `dbx.contributionId` 判断用哪种格式预选。

`bump-version.py` 只给 `connection-provider` 和主 workbench 的 label 加版本号，右键菜单与导入工作台保持功能名，否则菜单会变成 `kafka-Manager-x.y.z`。

**做不到的**：DBX 自己的「导入/导出」按钮/工具栏没有对应贡献点，插件无法往那里加行；文件夹节点也不在 `context-menu` 的 `menu` 枚举里（只有 connection / table / routine）。

入口统一放在连接右键菜单，共四条（导入 kafka-manager / 导入 kafka offset / 导出 kafka-manager / 导出 kafka offset）；各自对应一个 workbench id。**插件界面里不放导入导出按钮**（用户 0.6.11 明确要求）。

导入弹窗的文件选择器是 `multiple`，一次可选多个文件：每个文件独立解析（自动识别格式）后合并、去重。

## 0.66 右键菜单入口暂时隐藏（0.6.13）

`manifest.json` 里不再声明 `context-menu` 与四个 `.import.*` / `.export.*` workbench 贡献，所以右键菜单看不到那四行；**UI 代码（弹窗、解析、导出、`detectLinkIntent`）全部保留**。

被移除的 8 条贡献与其 zh-CN 文案存放在 `tools/context-menu-contributions.json`。恢复时：

1. 把该文件的 `contributions` 追加回 `manifest.json` 的 `contributions`
2. 把 `localizations` 合并回 `localizations['zh-CN']['contributions']`
3. `python tools/bump-version.py <新版本>` 后重新打包

## 0.65 链接（集群）数据与格式

侧栏「链接」是插件自己的集群清单，**不写 DBX 连接**。改动这里不需要动后端，但属于 `ui/` 变更，照样要重打包。

存储：`localStorage['km:links']` + 插件存储键 `links`，结构 `{v:1, groups:[string], links:[{id,name,host,url,favorite,group,createdAt}]}`。
打开一条链接时，前端把它合成 `{id: "link:<id>", host, config:{bootstrap_servers}}` 传给后端，后端只认地址，不需要 DBX 连接 id。

两种交换格式（`ui/app.js` 的 `parseLinkImport` / `buildLinkExport`）：

```json
{ "format": "kafka-manager", "version": 1, "groups": ["生产环境"],
  "links": [{ "name": "uat-正式", "url": "http://cmak:9000", "host": "10.0.0.11:9092", "favorite": true, "group": "生产环境" }] }
```

```xml
<?xml version="1.0" encoding="UTF-8" standalone="no"?>
<connections>
    <connection bootstrap_servers="10.0.0.11:9092" broker_security_type="PLAINTEXT" chroot="/"
      group="生产环境" groupId="1" host="" jaas_config="" name="uat-正式" port="2181"
      sasl_mechanism="PLAIN" version="VERSION_4_3_0"/>
    <groups><group id="1" name="生产环境"/></groups>
</connections>
```

这是 Offset Explorer「导出连接」的**原生结构**（属性而非子元素），导出会严格按这个结构生成；`url` / `favorite` 不在该格式里，需要这两项请用 kafka-manager 格式。

解析是宽容的：Offset Explorer 各版本的标签名不一致，所以会把 `<cluster>` 下所有后代按别名表匹配（`bootstrapServers` / `brokers` / `host` / `zkHost` …），属性与子元素都认；`PLAINTEXT://` 之类前缀会被剥掉。回归测试：`node tests/link-formats.test.js`。

## 0.7 改了前端就必须重新打包

`ui/app.js`、`ui/styles.css`、`ui/index.html` 的哈希都在包内 `checksums.json` 里。**任何前端改动（哪怕一行）都不能只改 Release 上的文件或只改候选哈希**，必须：

1. 递增版本（manifest + backend 两处）
2. 重新 `package`（CI 会重新生成四个平台）
3. 新 tag + 新 Release
4. 重新生成候选文件（sha256/size 全变）

审核方会逐包比对 `checksums.json` 与解包内容，改了不重打包会被打回。

## 1. 改版本号（一条命令，别手改）

```bash
python tools/bump-version.py 0.6.7
```

它一次改完三处，并保证互相一致：

| 位置 | 值 |
| --- | --- |
| `manifest.json` 的 `version` | `0.6.7` |
| `manifest.json` 的 `name`、每个 `contributions[].label`、zh-CN 本地化 | **`kafka-Manager-0.6.7`** |
| `backend/main.go` 的 `pluginVersion` | `0.6.7` |

> **为什么显示名要带版本号**：DBX 的「新建连接 → 插件」里显示的是 `contributions[].label`，插件列表显示 `manifest.name`。旧包（`com.ycfm.dbx.kafka-manager`）卸载不干净时会和 `com.guoba.kafka-manager` 同名并列，根本分不清。所以可见名统一为 `kafka-Manager-<版本>`。
> 校验：`node tests/manifest-naming.test.js`（名字、zh-CN、backend 版本、id 前缀一起断言）。
> 两个版本号不一致时，DBX 会报 **`Sidecar identity or protocol does not match manifest`**，插件装上也用不了。
> 商店规则：**已发布的资产不可覆盖**，任何字节变化都必须递增版本号。

## 2. 本地构建 + 自测

```bash
npx @dbx-app/plugin-cli package .
# dist/com.guoba.kafka-manager-<ver>-windows-x64.dbxp (+ .artifact.json)

# 必须：把新包复制到 DBX 安装目录，那里永远放当前要装的版本
tools/copy-to-dbx.sh
# copied: com.guoba.kafka-manager-<ver>-windows-x64.dbxp
#     to: D:/application/DBX
```

> 这是用户的硬性要求：**每次升级版本号后都要往 `D://application//DBX` 拷一份**。脚本按 mtime 取 `dist/` 里最新的 windows 包，目标目录可用 `DBX_PLUGIN_DIR` 覆盖。

装到本地 DBX，至少确认：能连上集群、能翻页、收藏/列宽等交互正常。

## 3. 提交并打 tag

```bash
git add -A
git commit -m "feat: <一句话说明>"
git tag -a v0.6.4 -m "v0.6.4"
git push origin main
git push origin v0.6.4
```

## 4. 创建 Release 触发 CI

`.github/workflows/plugin-release.yml` 订阅 `release: published`，会调用官方 reusable workflow 构建**未签名**候选包。

网页创建：<https://github.com/guoba1/dbx-kafka-manager/releases/new?tag=v0.6.4>

或用 API（本机 GCM 凭据可直接用）：

```bash
TOKEN=$(printf "protocol=https\nhost=github.com\n\n" | git credential fill | sed -n 's/^password=//p')
curl -s -X POST -H "Authorization: token $TOKEN" -H "Content-Type: application/json" \
  https://api.github.com/repos/guoba1/dbx-kafka-manager/releases \
  -d '{"tag_name":"v0.6.4","name":"Kafka Manager 0.6.4","body":"...","draft":false,"prerelease":false}'
```

### CI 的两个坑

1. **Go 版本**：工作流里 `go-version: "1.26.x"`，别再写成 1.22。
2. **macOS arm64 排队**：`macos-15` 免费跑者经常十几分钟不分配，导致整个 run 卡在 queued。当前用 `build-matrix` 只构建 4 个平台：

   | runner | target |
   | --- | --- |
   | ubuntu-24.04 | linux-x64 |
   | ubuntu-24.04-arm | linux-arm64 |
   | windows-2022 | windows-x64 |
   | macos-15-intel | darwin-x64 |

   需要 darwin-arm64 时，把 `{"runner":"macos-15","target":"darwin-arm64"}` 加回矩阵，并接受较长排队。

## 5. 验证 Release 资产

```bash
curl -s -H "Authorization: token $TOKEN" \
  https://api.github.com/repos/guoba1/dbx-kafka-manager/releases/tags/v0.6.4 \
  | python -c "import sys,json;[print(a['name'],a['size']) for a in json.load(sys.stdin)['assets']]"
```

应包含：各平台 `.dbxp` + `release-candidates.json`（CI 生成，结构是 `{plugin, artifacts[]}`）。

> CI 生成的 `release-candidates.json` 只是**商店同步用**的汇总，**不是**商店候选文件格式，别直接丢给 PR。

## 6. 生成商店候选文件

```bash
# 推荐：直接用 CI 汇总（四个平台的 sha256/size 一次生成）
# 先把 Release 里的 release-candidates.json 下载到 dist/rc.json
python tools/make-store-candidate.py \
  --repo guoba1/dbx-kafka-manager \
  --release-json dist/rc.json
```

单个本地构建也可以：`--artifact dist/<id>-<ver>-windows-x64.artifact.json`。

脚本从 `manifest.json` 读 `id / publisher / version`，并会**删掉** `store-pr/` 下 publisher 或 candidate 名不一致的旧文件。publisher 必须与 `manifest.json` 同值，否则签名工作流会拒（`manifest.publisher != candidate.publisher`）。

产物：

- `store-pr/publishers/guoba.json`（**仅首次上架需要**）
- `store-pr/candidates/com.guoba.kafka-manager.json`

本地校验：

```bash
git clone --depth 1 https://github.com/guoba1/dbx-store.git /tmp/dbx-store
cp store-pr/candidates/*.json /tmp/dbx-store/candidates/
cd /tmp/dbx-store && node scripts/validate.mjs
# 期望：schema 全过，只剩 "open candidate(s) awaiting DBX Store signing"
```

## 7. 更新上架 PR

**首次上架**：fork `t8y2/dbx-store` → 新分支 → 放 `publishers/guoba.json` + `candidates/<id>.json` → 开 PR（用官方模板填能力/权限/数据访问/侧车行为）。

**已上架后更新版本**：在自己的 fork 里替换 `candidates/<id>.json`（只改 `version` 和 `targets` 即可，其余字段会保留旧值），推到**同一个 PR 分支**或新开 PR。

```bash
cd /tmp/dbx-store
git checkout add-kafka-manager        # 或新建分支
cp <repo>/store-pr/candidates/com.guoba.kafka-manager.json candidates/
git commit -am "Update Kafka Manager to 0.6.4" && git push
```

维护者在 PR 下评论 `/sign` 或跑受保护工作流 `Sign plugin PR candidates`，签名后 CI 转绿、合并即上架。

## 8. 常见错误对照

| 现象 | 原因 | 处理 |
| --- | --- | --- |
| `go.mod requires go >= 1.26.0` | CI 用了 1.22 | 改 `go-version: "1.26.x"` |
| run 一直 `queued` | macOS 跑者不足 | 从 `build-matrix` 去掉 `macos-15` |
| `Sidecar identity or protocol does not match manifest` | manifest 与 main.go 版本不一致 | 两处同步 |
| 商店 CI `open candidate(s) awaiting DBX Store signing` | 正常现象 | 等维护者签名 |
| `git push` 报 `schannel: server closed abruptly` | 代理抖动 | 重试 2–3 次即可 |
| 插件报 `请填写 Broker 地址` | 工作台没拿到连接配置 | 已通过 `DBX_PLUGIN_DATA_DIR/connections.json` 兜底；仍报错则重开连接 |

## 9. 当前状态

- 源码：<https://github.com/guoba1/dbx-kafka-manager>
- 最新 Release：<https://github.com/guoba1/dbx-kafka-manager/releases/tag/v0.6.3>
- 上架 PR：<https://github.com/t8y2/dbx-store/pull/651>（审核中）
- 商店元数据：`.dbx-store.json`（首次上架/改文案时才需要动）
