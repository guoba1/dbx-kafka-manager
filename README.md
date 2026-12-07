# Kafka Manager for DBX

> 在 DBX 里直接看 Kafka：常用 Topic 收藏置顶、多分区并发拉取、消息 JSON 高亮。
> Go 侧车实现，没有 JVM，常驻内存只有几十 MB。

![Kafka Manager 主界面](docs/screenshots/overview.jpg)

## 为什么用它

桌面版 Kafka Manager 好用，但要装 Java、开一个独立窗口、还要在工具之间来回切。这个插件把它搬进 DBX 的工作台：**连接、主题、消息、消费组 Lag 全在一个标签页里**，关掉 DBX 就一起关掉，不用额外维护一套环境。

| | 传统工具 | 这个插件 |
| --- | --- | --- |
| 运行时 | JVM + 独立进程 | Go 静态二进制，随 DBX 启停 |
| 内存 | 数百 MB 起 | 常驻 20–40 MB |
| 切换成本 | 单独窗口 / 再开一个客户端 | DBX 标签页，和数据库连接并列 |

## 特色功能

### ⭐ 常用 Topic 收藏 + 置顶

天天排查的那几个主题，点一下星标收藏，写一句备注（比如"实时策略结果"），它们就会**固定显示在侧栏顶部**，和下面的全量主题列表同时可见。不用每次在几百个主题里翻。

<img src="docs/screenshots/favourites.jpg" width="380" alt="收藏区">

- 星标：已收藏实心黄，未收藏灰色描边
- 备注会同时显示在收藏卡片和消息页标题后面
- 收藏按连接隔离，切集群不会串

### ⚡ 多分区并发拉取

32 个分区的主题，如果串行拉，一页消息要等到天荒地老。插件把分区按轮转分到 **4 条独立连接**并行拉取，再按时间归并：

- 100 条：约 0.4 秒
- 1000 条：约 4 秒
- 10000 条：分页自动续拉，**不会超时**（状态栏实时显示"已加载 3000 / 10000"）

> 实测瓶颈在链路带宽（约 250 KB/s），代码侧已把"每分区多取 50%"的浪费去掉，只拉需要的量。

### 🔍 消息查看，为排查而生

<img src="docs/screenshots/detail.jpg" alt="消息详情">

- 分区 / 偏移量 / 时间戳 / 键 / 值 五列，**每列都能拖拽调宽**，宽度按主题记住
- 值列自动截断预览，**点开任意一行才拉完整消息**（≤256KB），列表页不会被大消息拖死
- 详情面板 JSON 自动高亮，键、值各自带复制按钮
- 支持最新 N 条 / 最早 N 条 / 从指定偏移量开始
- 搜索会在放大的候选窗口（数量 ×4，1200–4000 条）里过滤，并如实告诉你"扫了多少条"

### 📊 按 Topic 查消费组

点「消费组」只列**提交过这个 topic 位点**的消费组，带分区级 Lag，排查积压不用在几十个组里逐个点。

### 🔗 链接导入 / 导出（当前版本入口隐藏）

> 0.6.13 起右键菜单入口已隐藏、侧栏「链接」区块也已移除，底层解析/导出代码仍保留，恢复方式见 `tools/context-menu-contributions.json`。

设计上用于把常用的 Kafka 集群收进侧栏：名称、Broker 地址、控制台 URL、收藏标记，按分组归档；点一条就切换当前查询的集群，不用回 DBX 重新开标签页。

- 导入支持 **kafka-manager（JSON）** 与 **kafka offset（Offset Explorer XML）**，落地时可新建或选择分组，导入的条目全部归到该分组；名称与地址都相同的条目自动跳过
- 导出同样两种格式；`kafka-manager` 会带上 **名称 / URL / 主机 / 收藏 / 分组**，换机器或换人时可直接迁移
- 链接存在插件自己的存储里，不依赖 DBX 连接；导入后立刻能在侧栏点开
- 导入导出入口目前**暂时隐藏**（右键菜单项已从 manifest 移除，实现代码保留在 `tools/context-menu-contributions.json` 可随时恢复），插件界面里不放导入导出按钮
- 实现上支持一次选多个文件（可混格式，自动识别），条目落到所选分组；重复条目自动跳过
- 导出弹窗可选范围：全部 / 仅收藏 / 某个分组；点「导出…」会弹**系统保存对话框**，可自己选目录、改文件名（DBX 只允许插件在连接/表/例程节点加菜单，文件夹级别没有扩展点）

![链接与分组](docs/screenshots/links.png)

### 🧰 其它

- 主题详情：分区的 Leader / 副本 / ISR / 起止偏移 / 消息数
- 创建主题、删除主题、发送消息（都有二次确认）
- 连接字段极简：一个 **Broker 地址** 就够（`host`、`host:port` 或逗号分隔多 broker），支持 SASL / TLS
- 侧栏、详情区、列宽全部可拖拽，布局记在本地

## 安装

**方式一：DBX 插件商店**（审核中，通过后可直接搜 "Kafka Manager"）

**方式二：本地安装包**

1. DBX → 插件中心 → 设置 → 打开「允许安装未签名开发包」
2. 安装 `dist/*.dbxp`
3. 新建连接，类型选 **Kafka（Kafka Manager）**，填 Broker 地址

## 使用

```
新建连接（类型 Kafka Manager，填 10.0.0.11:9092）
  └─ 打开 → 左侧主题列表
       ├─ 点主题 → 看消息（分区 / 数量 / 搜索）
       ├─ 星标 → 收藏并置顶
       └─ 顶部「消费组」→ 该主题的 Lag
```

## 技术实现

```
dbx-kafka-manager/
├── manifest.json          # 连接提供者 + 工作台声明
├── .dbx-store.json        # 商店展示信息（名称/描述/标签/权限）
├── dbx-plugin.toml        # 打包配置（Go 后端）
├── ui/                    # 沙箱前端（原生 JS，无框架、无 CDN）
│   ├── index.html
│   ├── styles.css
│   └── app.js
├── tests/                 # 回归测试（jsdom）
│   ├── group-name-xss.js
│   └── link-formats.test.js
└── backend/               # Go sidecar（JSON-RPC over stdio）
    ├── main.go            # 方法分发、连接注册表、panic 兜底
    ├── kafka.go           # franz-go 客户端、元数据/消息/生产/消费组
    └── store.go           # 连接地址缓存（不存密码）
```

**安全边界**：工作台的 CSP 是 `script-src 'unsafe-inline'`，`connect-src 'none'` 只能挡住网络外传、挡不住 RPC。所以所有来自 Kafka 的字符串（消费组名、key、header、消息体）都按不可信输入处理：

- `openModal()` 内部统一 `esc(title)`，调用方只传纯文本
- 行数据不写进 `data-*` 再回读（属性会实体解码，等于原文回灌），改用 `data-index` + 数组下标
- 消息体、key、header 一律 `esc()`，`setHeader()` 只有显式传 `titleHtml` 才注入 HTML
- 回归测试：`npm i jsdom --no-save && node tests/group-name-xss.js`（恶意组名必须按纯文本渲染）

**低内存的几个关键点**：

| 措施 | 效果 |
| --- | --- |
| Go 静态二进制（无 JVM / 无 Node 运行时） | 常驻 RSS 20–40 MB |
| `debug.SetMemoryLimit(192MiB)` + `GOGC=40` | 堆有硬上限，不随浏览增长 |
| `FetchMaxBytes 6MiB` / `FetchMaxPartitionBytes 1MiB` | 单次拉取窗口固定 |
| 列表页消息值截断，详情按需拉取 | 列表载荷恒定 |
| 前端零框架，表格只渲染当前页 | DOM 节点少 |
| 主题列表 60 秒缓存 + localStorage 镜像 | 切标签页不重复拉几千个 topic 的元数据 |

**查询提速的三个阶段**（都记录在 PR 里）：

1. 复用 consumer + `SetOffsets`，不再每次 Remove/Add 分区（触发元数据刷新）→ 2.6s → 0.4s
2. 候选数从 `1.5N/分区数` 收敛到 `N/分区数+2`
3. 分区 4 路并发拉取，突破单连接 250 KB/s 的窗口上限

## 构建与发布

```bash
# 改版本号（同时把 DBX 里的显示名同步成 kafka-Manager-<版本>）
python tools/bump-version.py 0.6.7

# 本地打包（需要 Go 1.26+，franz-go 的要求）
npx @dbx-app/plugin-cli package .

# 产物
dist/com.guoba.kafka-manager-<version>-windows-x64.dbxp
dist/com.guoba.kafka-manager-<version>-windows-x64.artifact.json
```

完整的发版与上架流程见 **[docs/RELEASE.md](docs/RELEASE.md)**（含版本号规则、CI 矩阵、商店 PR 步骤）。

## 许可

MIT
