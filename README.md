# MPTCP 双链路断链补传演练台

一个可本地运行的 Flask 小工具，用来演示 **MPTCP 风格的多路上传语义**：

- 两条模拟子流（A / B）分别维护自己的在途队列；
- 接收端只按 **连续字节** 推进数据级累计确认（DATA ACK）；
- 单条子流收到片段只算 **子流确认**，发送端不会因此释放副本；
- 断掉一条链路后，用剩余链路补送所有未获数据级确认的片段；
- 迟到副本不会重复写入接收端；
- 乱序缓存按 **片数** 设上限，满缓存时仍会收下“正好补齐缺口”的片段。

## 快速开始

```bash
docker compose up --build
```

打开 <http://127.0.0.1:8000>。

不使用容器时：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
flask --app mptcp_drill.app run --port 8000      # 或 python3 -m mptcp_drill.app
```

## 页面怎么用

1. **建立演练**：选择一个小文件（上限 1 MiB），设置乱序缓存上限（0–256 片）。
   每片字节可留空，系统会按文件大小自动切分，使片数不超过约 128。
2. **投递**：在链路卡片上点“投递一片”（进入该链路的在途队列），再点“到达一片”
   把该链路的在途片段交给接收端。也可以在片段方格上点选片号，指定乱序片。
3. **观察两级确认**：
   - 顶部“数据级确认”按连续字节显示，缺口存在时不会前进；
   - “子流确认”是 A/B 两条链路各自的到达次数；
   - “发送端保留”列出已发送但还未被数据级确认覆盖的片段，其中会单独标出
     “子流已确认但仍在保留”的数量。
4. **断链演练**：点“断开 A/B”。断开后该链路不能再发新片段，其现有在途片段
   仍留在队列里；点“迟到放行在途”可以模拟这些片段最终晚到（仅对已断开链路开放）。
5. **补传**：在剩余链路点“补送未确认”或快捷按钮“双路补送”，
   发送端会把所有未被数据级确认覆盖的片段按轮转重新排队。
6. **下载**：全部连续收齐后，“下载接收端文件”变为可用，下载内容与上传原文件
   逐字节一致（页面上显示 SHA-256 前缀）。

## 关键语义

| 概念 | 实现位置 | 说明 |
| --- | --- | --- |
| 子流在途队列 | `LinkState.inflight` | 每片独立排队，断链后仍保留 |
| 子流确认 | `Piece.subflow_acks` / `ack_links` | 到达即记账，**不释放**发送端副本 |
| 数据级确认 | `DrillSession.data_ack` | 只随 `rcv_next` 连续前缀推进 |
| 发送端保留 | `snapshot()["sender"]` | 已发送且 `end > data_ack` 的片段 |
| 乱序缓存 | `DrillSession.cache` | 以片计数，`cache_cap` 可设为 0 |
| 满缓存补缺口 | `_receive()` / `_accept_contiguous()` | 缺口片段直接按序接收并连带排出缓存 |
| 迟到副本去重 | `_receive()` 的 `duplicate` 分支 | 已交付或已缓存的片段直接丢弃 |
| 断链补传 | `retransmit()` | 只排入 `end > data_ack` 且不在目标链路在途的片段 |

补充说明：

- “发送端保留”只统计 **已经发送过** 的片段；尚未发送的片会单独以“未发送 N 片”显示。
- 满缓存时被拒的片段仍计入子流确认（它确实到达了该子流），因此会出现在
  “保留且子流已确认”的计数里，等待补送或重传。
- `retransmit("both")` 在两条链路都在线时轮转分配，同一片段不会在同一链路的
  在途队列里出现两次；对单条链路调用则只补该链路缺的片段。
- 缓存上限校验：0 ≤ cap ≤ 256；文件上限 1 MiB；每片 64–65536 字节（留空自动），
  总片数不超过 512。页面另外限制响应头（CSP、`nosniff`、禁止嵌入），文件名会
  剥离路径后写入页面。

## API

| 方法与路径 | 用途 |
| --- | --- |
| `POST /api/session` | multipart：`file`、`cache_cap`、可选 `piece_size`，新建演练（单例） |
| `GET /api/state` | 当前完整状态快照 |
| `POST /api/dispatch` | `{link, seq?}`，把片段放入链路在途队列；`seq` 省略则自动选下一片 |
| `POST /api/arrive` | `{link, seq?}`，让一个在途片段到达接收端 |
| `POST /api/arrive_all` | `{link}`，该链路的在途片段全部到达 |
| `POST /api/link` | `{link, up}`，断开 / 恢复链路 |
| `POST /api/retransmit` | `{link: "A" \| "B" \| "both"}`，补送未获数据级确认的片段 |
| `POST /api/release_inflight` | `{link}`，断链后在途片段迟到到达 |
| `GET /download` | 完整拼出后下载 |
| `GET /healthz` | 健康检查 |

## 测试与自测

```bash
python3 -m pytest -q                 # 31 个单元 + Web API 测试
python3 scripts/e2e_drill.py http://127.0.0.1:8000   # 真实 HTTP 端到端
node scripts/ui_smoke.js http://127.0.0.1:8000       # 可选，需要 npm i jsdom@24
```

端到端脚本 `scripts/e2e_drill.py` 的固定场景（满缓存 + 断链补传）：

1. 缓存上限 3，先让 #1/#2/#3 乱序到达，缓存占满；
2. #6 到达时因缓存满且非缺口被拒；
3. #0 到达时虽缓存已满，仍被接收，数据级确认推进到 4 片；
4. 其余 20 片全部排到链路 A 后断开 A；
5. 用链路 B 补送并全部到达，发送端保留清零；
6. 放行 A 的 20 个在途迟到副本，数据级确认不前进、全部按重复丢弃；
7. 下载内容与原文完全一致。

## 实测结果（2026-11-30）

在交付环境中运行：

- `python3 -m pytest -q` → **31 passed**
- `python3 scripts/e2e_drill.py` → 全部 11 项 PASS，含满缓存补缺口、断链补传、
  迟到副本去重、下载 SHA-256 一致
- `node scripts/ui_smoke.js`（jsdom 驱动真实页面按钮）→ 14 项 PASS
- gunicorn 入口（与容器相同的 `docker-entrypoint.sh`）下重跑 e2e → 通过
- `docker compose config` 校验通过

**未能实测**：交付沙箱内没有 Docker 守护进程（也没有权限创建用户命名空间），
因此无法执行 `docker compose up --build` 本身。Dockerfile 的依赖、gunicorn
启动命令与健康检查路径已在本机以相同命令验证；镜像构建与容器健康检查
需要在有 Docker 的机器上再跑一次。

## 未完成项 / 已知限制

- **单会话、进程内存**：`DrillStore` 只保留最近一次演练，刷新页面会保留状态，
  但服务重启即丢失；因此 gunicorn 固定 1 worker、8 threads，不能横向扩容。
- **不是真实 MPTCP**：这是应用层模拟（显式“投递 / 到达 / 断链”），不发生真实
  内核 MPTCP 子流、DSS 选项或重传计时器行为；用于理解累计确认与保留语义。
- **断链时机**：断开只阻止新发送，已入队在途的片段要么由用户“迟到放行”，要么
  永远留在队列里；没有自动超时重排。
- **文件大小上限 1 MiB、片数上限 512**：为页面可读性做的限制；更大的文件需要调大
  `core.py` 中的常量并接受更长的片段网格。
- **无认证、无持久化、无多用户**：仅适合本机演练，不应直接暴露到公网。
- **UI 测试依赖 jsdom**，未放入 `requirements.txt`，属可选开发验证。

## 目录结构

```
mptcp_drill/
  core.py          协议模型：片段、链路、在途队列、两级确认、乱序缓存
  app.py           Flask 路由与 JSON API
  templates/index.html
  static/drill.js  页面交互与渲染
  static/style.css
tests/            pytest：协议语义、Web API、注入安全
scripts/
  e2e_drill.py     真实 HTTP 端到端演练（满缓存 + 断链补传）
  ui_smoke.js      可选 jsdom 页面冒烟测试
Dockerfile / docker-entrypoint.sh / docker-compose.yml
```
