# Kafka Manager 0.6.14 更新说明

已上架插件的新版本更新 · 仅新增候选文件，未改动 listing 与 catalog

| 项目 | 值 |
| --- | --- |
| 插件 ID | `com.guoba.kafka-manager` |
| publisher | `guoba` |
| 版本 | `0.6.14` |
| 商店 PR | [#661](https://github.com/t8y2/dbx-store/pull/661) |
| Release | [v0.6.14](https://github.com/guoba1/dbx-kafka-manager/releases/tag/v0.6.14) |
| 源码标签 | [v0.6.14](https://github.com/guoba1/dbx-kafka-manager/tree/v0.6.14) |

> 0.6.5 已合并并签名上架。本次是同一插件的小版本更新，只动工作台界面，不改插件身份、权限与网络行为，便于快速复核。

## 本次改了什么

- **侧栏精简**：移除「链接」区块（标题、分组、新建入口），工作台回到「收藏 + 主题树」两段式布局，恢复最初的 4 行网格。
- **显示名带版本号**：DBX 的连接选择器与插件列表显示 `kafka-Manager-0.6.14`，同一插件多版本并存时可直接区分。此前 `ycfm` / `guoba` 的混淆正是缺少这一区分导致的。
- **入口收敛**：右键菜单里的插件导入/导出项已隐藏（对应清单声明移出 manifest，实现代码保留），避免出现点了没反应的入口。
- **细节修复**：设置面板 `hidden` 被 `display:grid` 覆盖导致多余字段显示；若干文案与空态调整。

**保持不变**：插件 ID 与 publisher；权限列表与 0.6.5 完全一致；无网络请求、无遥测；连接缓存仍只存地址与 SASL 用户名。
**随之保留**：0.6.5 的消费组名 XSS 修复；模态框标题统一转义、行数据按索引寻址；回归测试 `tests/group-name-xss.js` 仍在跑；原生二进制、无子进程、无监听端口。

## 产物与哈希

| target | size (bytes) | sha256 |
| --- | --- | --- |
| `darwin-x64` | 7,383,688 | `819e3b1460246ed7cebf0db301646db693f04ed27792dc74d4d86cab2a2fbf19` |
| `linux-arm64` | 6,593,919 | `4fff0e5c8f960124f15ffd69e2429804a27d3ae8f812dac4620620e767bde9eb` |
| `linux-x64` | 7,209,044 | `032aab1ea2863f6d00f57c82f03b3129e3fc6e3d504dca524aac47cb9b30996f` |
| `windows-x64` | 7,209,262 | `7c692ef13ddd1e14c382b72faed51f51a4a7767b93a4484c563a70f67e32d5b8` |

> 数据来自 CI 生成的 `release-candidates.json`，与 `candidates/com.guoba.kafka-manager.json` 完全一致，非手工填写。

## 已做的核验

- **哈希一致**：candidate = Release 资产 = GitHub asset digest
- **回下载复算**：windows-x64 重新下载后 sha256 与 candidate 一致
- **包内身份**：manifest 的 id / version / publisher 与 candidate 相同
- **完整性**：`checksums.json` 覆盖 `ui/app.js` 等 7 个条目，全部通过
- **未签名**：包内无 `signature.json`
- **源码对应**：二进制 buildinfo 的 `vcs.revision` 指向 v0.6.14 标签提交
- **本地运行**：DBX 0.6.77-beta 下连接、主题、消息、消费组均正常
- **测试**：manifest 一致性、XSS 回归、link 格式测试全过

## 与商店规则的对齐

PR 只新增 `candidates/com.guoba.kafka-manager.json`，其中只含新版本相关字段（version / source / releaseNotes / targets）；`plugins/com.guoba.kafka-manager.json` 与 `catalog/index.json` 均未手工修改，交由签名工作流生成。该版本尚未出现在已签名列表中，也未出现在 `revoked.json` 中。

## CI 状态

`Validate catalog = failure`，原因是等待签名，不是候选文件错误：

```
Catalog contains 1 open candidate(s) awaiting DBX Store signing:
com.guoba.kafka-manager@0.6.14.
A DBX maintainer must review the pull request and run the
'Sign plugin PR candidates' workflow on it.
```

维护者 review 后运行 **Sign plugin PR candidates** 即会转绿，并把本版本写入 plugins 与 catalog。

## 已知限制

本次仍无 `darwin-arm64`：免费 macOS arm64 runner 排队时间不可控（此前实测 14 分钟以上仍 queued），因此矩阵维持四平台；Apple Silicon 用户暂用 `darwin-x64`（Rosetta）。
