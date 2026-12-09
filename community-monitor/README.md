# 多源消息实时监控与自动分类系统 使用指南

本程序是一个**单文件、一键运行**的多渠道信息监控与 LLM 自动分类工具（[qq_group_monitor.py](qq_group_monitor.py)），支持同时采集 **QQ 群消息（含掉线重连回溯补抓）**、**知乎关注流/关键词搜索**、**GitHub Issues / PR / Discussions 及回复**，统一存入本地 SQLite 数据库，并提供 **内置本地网页查看面板** 与 **LLM 自动分类**。

---

## 一、快速上手（3 步跑起来）

### 1. 环境准备
- 安装 **Python 3.10+**。
- 无需手动安装第三方库：脚本启动时会自动检测并安装所需的 `websockets`（以及开启知乎监控时的 `playwright`）。

### 2. 配置账号信息
打开同目录下的配置文件 [qq_monitor_config.json](qq_monitor_config.json)（若不存在，首次运行 `python qq_group_monitor.py` 会自动生成空模板），填入你要监控的 QQ 号：

```json
"accounts": [
  {
    "qq": 你的QQ号,
    "password": "",
    "enabled": true,
    "ws_url": "ws://127.0.0.1:3001",
    "access_token": "",
    "include_groups": [],
    "exclude_groups": [],
    "protocol": {
      "mode": "napcat",
      "command": "",
      "cwd": "",
      "startup_timeout": 180.0
    }
  }
]
```

### 3. 一键启动与首次扫码
在终端执行：
```bash
python qq_group_monitor.py
```
- **首次运行**：脚本会自动下载并解压免签名服的 `NapCatQQ` 离线包到 `runtime/napcat/` 并启动。
- **高清扫码登录**：打开浏览器访问 **`http://127.0.0.1:8080`**，点击右上角 **“登录二维码”** 按钮，用手机 QQ 或 TIM 扫码授权登录。
- 登录成功后，登录凭证会自动保存在本地，**后续重启脚本将自动无感快速登录，无需再次扫码**。

---

## 二、核心功能与配置详解

所有配置项均在 [qq_monitor_config.json](qq_monitor_config.json) 中管理：

### 1. 多 QQ 号与群黑白名单（`accounts`）
支持在 `accounts` 数组中配置多个 QQ 号并发监控（注意每个启用账号的 `ws_url` 端口需不同，如 `3001`、`3002`）：

| 字段 | 说明 |
|---|---|
| `qq` | 必填，要监控的 QQ 号（正整数）。 |
| `password` | 可选，QQ 密码；留空则使用二维码/历史凭证登录。 |
| `enabled` | `true` 启用该账号，`false` 暂不启用。 |
| `ws_url` | OneBot v11 正向 WebSocket 地址（默认 `ws://127.0.0.1:3001`）。 |
| `include_groups` | **群白名单**：填群号数组（如 `[123456, 654321]`）则**只抓这些群**；留空 `[]` 表示抓该账号加入的所有群。 |
| `exclude_groups` | **群黑名单**：填群号数组，始终忽略这些群（优先级高于白名单）。 |
| `protocol.mode` | `"napcat"`（默认推荐，自动下载托管免签名服 NapCatQQ）、`"lagrange"`（自动托管 Lagrange.OneBot）、`"custom"`（自定义启动命令）、`"external"`（连接已手动运行的外部协议端）。 |

> **掉线回溯补抓机制**：脚本为每个群维护本地消息水位线（`message_seq` / `message_id` / `timestamp`）。无论是网络闪断、QQ 掉线重连还是脚本重启，上线后都会自动按页向前回溯补抓掉线期间遗漏的群消息，并在网页端标注为 **`补抓`**，严格幂等去重。

---

### 2. 知乎信息监控（`zhihu`）
利用本机真实浏览器（优先自动复用 Edge / Chrome）+ 原生 JSON 响应拦截，低风控采集知乎动态：

```json
"zhihu": {
  "enabled": true,
  "profile_dir": "runtime/zhihu_profile",
  "headless": false,
  "follow_enabled": true,
  "keywords": ["哥德巴赫猜想", "歌德巴赫猜想"],
  "question_urls": [],
  "poll_interval_min": 600,
  "poll_interval_max": 1200
}
```
- **首次登录**：当 `enabled: true` 且 `headless: false` 时，首次启动会弹出浏览器窗口，请在窗口中登录一次知乎账号，登录态会持久化保存在 `runtime/zhihu_profile`。
- **后台静默**：登录过一次后，可将 `headless` 改为 `true` 切换为后台无窗口运行。
- **采集范围**：定时巡检关注流（`follow_enabled`）、按时间排序的关键词搜索（`keywords`）以及指定问题页（`question_urls`）。

---

### 3. GitHub 帖子与回复监控（`github`）
定时拉取指定 GitHub 仓库的 **Issues / PR 主帖与评论回复**、**Discussions 讨论帖、一级评论与二级楼中楼回复**：

```json
"github": {
  "enabled": true,
  "repos": ["CGandGameEngineLearner/goldbach-proofs"],
  "token": "",
  "use_gh_cli": true,
  "include_issues": true,
  "include_discussions": true,
  "poll_interval": 180.0,
  "per_page": 30
}
```
- **认证方式**：默认开启 `use_gh_cli: true`，会自动复用本机 `gh auth token` 的登录态（5000 次/小时额度，且支持 GraphQL 拉取 Discussions 二级回复）；也可在 `token` 字段手动填入 GitHub Personal Access Token。

---

### 4. LLM 自动分类（`llm`）
后台异步将新采集的消息（QQ 群 / 知乎 / GitHub）自动归类，兼容所有 OpenAI `/chat/completions` 格式接口（DeepSeek API 或本机 Ollama）：

```json
"llm": {
  "enabled": true,
  "base_url": "http://127.0.0.1:11434/v1",
  "api_key": "ollama",
  "model": "qwen2.5:7b",
  "categories": ["重要进展", "bug反馈", "负面情绪", "无价值信息"],
  "system_prompt": "",
  "batch_size": 1,
  "poll_interval": 3.0,
  "timeout": 30.0,
  "classify_backfilled": false
}
```
- **使用本机 Ollama（零成本推荐）**：根据实测基准，`qwen2.5:7b` + `batch_size: 1` 是本地模型中格式 100% 合规且准确率达标的推荐配置（先执行 `ollama pull qwen2.5:7b`）。
- **使用云端 DeepSeek API**：将 `base_url` 设为 `"https://api.deepseek.com/v1"`，`model` 设为 `"deepseek-chat"`，`api_key` 填入你的 API Key，`batch_size` 可设为 `10`。

---

## 三、查看与导出数据

### 1. 内置本地网页查看面板（推荐）
程序运行期间会自动开启本地网页服务，浏览器打开：
> **`http://127.0.0.1:8080`**

- **多维筛选**：支持按监控 QQ 号、群/渠道（包含各个 QQ 群、`知乎·关注动态`、`知乎·关键词搜索`、`GitHub·Issues与回复`、`GitHub·Discussions与回复`）、LLM 分类标签、关键词以及“仅看补抓消息”过滤。
- **分类理由查看**：鼠标悬停在紫色的分类标签上，可查看 LLM 给出的分类理由。
- **一键导出 CSV**：点击右上角 **“导出 CSV”**，即可按当前筛选条件导出带 UTF-8 BOM 的 `qq_group_messages.csv`，Excel 双击直接打开不乱码。

### 2. 纯离线网页查看模式
如果只想查看历史数据库、不启动 QQ/知乎/GitHub 抓取，可执行：
```bash
python qq_group_monitor.py --web-only
```

### 3. 直接读取 SQLite 数据库
所有数据均保存在 `qq_group_messages.db`（WAL 模式，支持边抓边读），可直接用 DBeaver / DB Browser for SQLite 打开：
- `messages` 表：存储所有消息正文、发送者、时间戳、`is_backfilled`（是否补抓）、`category`（分类结果）及 `category_reason`（分类理由）。
- `groups` 表：存储监控的群列表与各群的同步水位线。
- `sync_state` 表：记录各监控账号的最后在线与离线时间。

---

## 四、常见问题排查

1. **国内网络下载 NapCatQQ / Lagrange 缓慢或失败**
   - 在 [qq_monitor_config.json](qq_monitor_config.json) 的 `napcat.github_mirror` 中填入 GitHub 加速镜像前缀（例如 `"https://gh-proxy.com"`），或手动下载 `NapCat.Shell.Windows.Node.zip` 放到 `runtime/napcat/NapCat-Windows-Node.zip`。
2. **终端里的登录二维码变形扫不上**
   - 请直接打开网页 `http://127.0.0.1:8080` 点击右上角 **“登录二维码”** 查看未失真的高清原图，或打开 `runtime/napcat/accounts/<你的QQ号>/napcat/cache/qrcode.png`。
