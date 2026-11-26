# 备份校验调度演练台（Flask + 双 SQLite 库 + Docker Compose）

一个可反复演练“备份校验每 10 分钟一班、到点后 3 分钟内补建 Job、前班运行中本班等待、
满 3 分钟跳过、回执丢失后仍可从集群查回原 Job、并发调度不重不串”的交互演练台。

- 值班员可在页面上：**推进模拟时钟 → 触发调度 → 结束 Job**，并可布置一次性“丢回执”故障、
  按班次/一键从集群查回 Job。
- **演练控制库 `drill.db`** 保存模拟时钟、班次状态、调度尝试、事件流。
- **模拟集群库 `cluster.db`** 独立保存真正的 Job，带幂等唯一键和
  “同一备份库至多一个 RUNNING”的部分唯一索引。
- 两个库都在 `DATA_DIR`（容器内 `/data`），Compose 用命名卷持久化，重启后接着演练。
- **换数据卷后自动“启动核对”**：首页顶部显示控制库 `drill.db` 与集群库 `cluster.db`
  各自的文件/结构/演练号状态，并裁决 `ready / pairable / blocked`。空卷首启与“重置”
  会给两库写入**同一个新演练号**；缺库、两库号不一致、只有一库有号时，页面中文说明原因，
  **服务端对所有演练写接口返回 409 并保留原库文件**；两份结构完整但都无号的旧卷，
  值班员可在网页一键**确认配对（原地补同一个号，班次/Job/时钟全保留）**。
  配对/重置/首启引导带崩溃意图 marker 与跨进程文件锁，中途被杀/重启后自动前滚，
  演练写操作只会落到“完整配好的一对库”上。详见[第 6 节](#6-启动核对与双库配对机制换卷需求)。

---

## 1. 快速开始

### 1.1 推荐：Docker Compose

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

- 页面：<http://localhost:8000>
- 健康检查：<http://localhost:8000/api/health>
- 数据持久化在 Compose 命名卷 `drill-data`（映射容器 `/data`，内含 `drill.db`、`cluster.db`）。

```bash
docker compose restart        # 重启：时钟/班次/Job 全保留
docker compose down           # 停止但保留数据卷，再 up 仍可接着练
docker compose down -v        # 连数据卷一起删除（恢复全新演练）
```

### 1.2 本地直接运行（不用 Docker）

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 方式 A：Flask 自带服务器
python -m app.web             # http://127.0.0.1:8000

# 方式 B：与 Docker 完全一致的多 worker 启动方式
DATA_DIR=./data gunicorn --preload --workers 4 \
  --bind 127.0.0.1:8000 app.web:app
```

不设 `DATA_DIR` 时，两个 SQLite 库默认落在仓库根目录 `./data/`（已被 `.gitignore` 忽略）。

### 1.3 自动化核验脚本

```bash
# 核心状态机/并发/重启单测（只用标准库 + 本仓库代码）
PYTHONPATH=. python3 -m unittest tests.test_drill -v

# 对已启动服务做 18 项 HTTP 端到端核验（含 12 并发、丢回执、超期、查回）
pip install requests
BASE_URL=http://127.0.0.1:8000 DATA_DIR=./data python3 scripts/e2e_check.py

# 换卷/配对/中断专项：自动起停 4-worker gunicorn，38 项真机检查
# （错挂一库、缺库、旧卷配对、配对并发、marker 前滚、4 轮 SIGKILL 混沌）
PYTHONPATH=. python3 scripts/boot_pair_check.py
```

### 1.4 换数据卷后，值班员三句话判断

打开首页，最上方“**启动核对 · 控制库与集群库能否一起用**”：

1. **绿色 `双库已配对 · 可正常演练`**：两库结构完整、演练号相同，正常用。
   空数据卷第一次 `up` 时会自动走到这里（日志有 `[boot-check] ... 空数据卷首次启动…`）。
2. **蓝色 `两份无号旧库 · 待值班员确认配对`**：常见于升级前的旧命名卷，两库结构完整、
   有班次和 Job，但都没有演练号。核对确实是一对后点“**确认配对（原地补同一个演练号）**”，
   不删数据；完成后即可演练。
3. **红色 `…不能配套使用 · 演练写操作已停用`**：缺库 / 路径被挂成目录 / 空文件 /
   非 SQLite / 损坏 / 结构不全 / **两库演练号不一致** / **只有一库有号**。
   面板会逐条列出两个文件的路径、文件状态、表结构、演练号与存量行数，并给出处理建议；
   此时所有推进时钟、调度、结束 Job、布置故障、查回等 POST 都会收到
   `409 pair_not_ready`，原库字节不变。挂回正确的卷后点“重新检测”，或明确确认后
   “重置两库”。

接口化核对：`GET /api/boot`（别名 `/api/boot-check`、`/api/drill/boot`、`/api/pair/status`）；
配对：`POST /api/drill/pair`（别名 `/api/pair`、`/api/pair/confirm`）。

---

## 2. 需求 → 实现对照

| 题目要求 | 实现方式 |
| --- | --- |
| 每 10 分钟一班，到点起 3 分钟可补建 | 固定网格 `due_ts = 锚点 + k*600`，`deadline_ts = due_ts + 180`；`now >= deadline` 即“满 3 分钟”判跳过，`deadline-1s` 仍可建（有边界单测） |
| 推进时钟 / 触发调度 / 结束 Job | 页面按钮 + JSON API：`/api/clock/advance`、`/api/scheduler/run`、`/api/jobs/<id>/finish` |
| 模拟集群用 SQLite **独立**保存 Job | 独立文件 `cluster.db` 与独立模块 `app/cluster.py`；控制面 `drill.db` 只存“关联结果”，不是 Job 真相源 |
| 创建成功后丢一次回执 | 每个备份库一个一次性开关，故障标记在集群创建事务内与 Job 插入**同一事务原子消费**，恰好丢一次；抛 `ReceiptLost`，且异常刻意不带 Job ID |
| 前班运行中，本班等它结束再补 | 调度时查集群同库 `RUNNING` Job → 本班保持 `WAITING` 并记录 `blocked_by_job_id`；结束前班后再次触发，窗口内即补建 |
| 满 3 分钟就跳过 | 到截止后触发调度 → `SKIPPED`，原因细分为 `BUSY_TIMEOUT`（前班占用到期）/ `WINDOW_EXPIRED`（无人占用但超期）/ `LOST_RECEIPT_EXPIRED`（回执丢失且补跑到期） |
| 每班最多一个 Job | 每班一个确定性幂等键 `backup-verify:<repo>:<due_ts>`，集群库 `idempotency_key UNIQUE`；窗口内重试走幂等重放，返回原 Job |
| 同一备份库不能同时两班运行 | 集群库部分唯一索引 `ux_jobs_one_running_per_repo ON jobs(repo_id) WHERE status='RUNNING'`，加 `BEGIN IMMEDIATE` 内“查占用→插入”，索引做并发兜底 |
| 并发调度以实际创建时的时间和占用为准 | 调度轮次在控制库 `BEGIN IMMEDIATE` 内**重读模拟时钟**并串行化；最终时间用该值写入 Job，占用以集群创建事务/唯一索引在 INSERT 瞬间裁决（有 24 线程调度 + 20 线程抢占用测试） |
| 重启后接着演练 | 模拟时钟、班次、事件、故障开关、Job 全部落盘；两个 Engine 均为“每次操作新开短连接”，多 worker/重启无内存状态 |
| 页面按班次显示等待/跳过/已建 | 班次表展示：未到点 / 等待补建 / 等待前班 / 窗口已过待判定 / 已建 / 已跳过，以及回执丢失、查回来源、倒计时、Job 状态与操作 |
| 回执丢了、补跑到期，仍能查回原 Job | 任意时刻可 `POST /api/shifts/<id>/lookup` 或 `/api/reconcile`，按幂等键直查 `cluster.db`；查到后班次转 `CREATED / LOOKUP`，并保留“曾跳过、超期后查回”标记与事件 |
| **换卷后知道两库能否一起用（本次）** | `app/pairing.py` 只读体检 + 演练号裁决；首页顶部“启动核对”面板（SSR 直出 + 5s 动态刷新）展示两文件路径/文件状态/表结构/演练号/存量行数与中文原因；`GET /api/boot` |
| **空卷首启 / 正常重置两库同号** | 启动见两主文件皆无 → marker + 建两库并写同一个新 `drill_id`；`/api/drill/reset` 删旧文件后重建为同号新对 |
| **缺库 / 异号 / 只有一库有号：说明 + 拒写 + 保留原文件** | 裁决 `blocked` 并给 `reason_code` 与建议；所有演练写经 `before_request` + `Engine.guarded_write` 双闸返回 `409 pair_not_ready`；体检全程 `mode=ro`，错挂场景下两库 sha256 不变（有实测） |
| **两份完整无号旧库网页配对、原地补号、保留班次/Job** | `pairable` 时 `POST /api/drill/pair`，生成同一新号分别幂等写入 `meta`/`cluster_meta`，不删表不删行；班次、事件、Job、模拟时钟全保留（有实测） |
| **配对/重置交错或中途重启，写只落完整一对** | `app/coord.py` 进程内 RW 锁 + `flock` 共享/排他；写操作持共享锁期间体检并执行，配对/重置持排他锁；`.drill-pair.json` 意图 marker + 启动幂等前滚，SIGKILL 混沌实测收敛 |

预置了两个备份库 `repo-alpha`、`repo-beta`：同库互斥，不同库的 Job 可以同时运行。

---

## 3. 状态机与关键时序

班次在控制库只有三态：`WAITING / CREATED / SKIPPED`，页面再派生出更细的展示桶
（`ready / blocked / expired_pending / created / skipped / upcoming`）。

一轮 `run_scheduling(repo_id?)`（`app/engine.py`）：

1. 控制库 `BEGIN IMMEDIATE`，在事务内重读 `sim_now_ts`（推进时钟也要拿同一把写锁，
   因此不存在“判定后时钟被别的请求改掉”的窗口），并补齐网格班次。
2. 取所有 `due_ts <= now` 且 `WAITING` 的班次，按库、到点时间升序处理。
3. `now >= deadline_ts` → 记 `SKIPPED`（保留 `pending_lost_receipt`，不影响事后查回）。
4. 先按幂等键查集群：若已有 Job（丢回执后的窗口内重试）→ 直接关联为
   `CREATED / IDEMPOTENT_RETRY`，不重复建。
5. 查同库 `RUNNING`：有 → 记 `blocked`，本班继续等待。
6. 调 `ClusterDB.create_job()`：集群库 `BEGIN IMMEDIATE` 内再查幂等键、查占用、INSERT，
   并靠两条 UNIQUE/部分唯一索引兜底；返回正常回执，或在提交后抛一次性 `ReceiptLost`，
   或在 INSERT 撞占用时抛 `RepoOccupied`（调度端据此回到等待）。
7. 收到回执才把班次置 `CREATED` 并写 `cluster_job_id`；丢回执只置 `pending_lost_receipt=1`。

> 设计上“推进时钟”不会偷偷触发调度，必须由值班员显式点“触发调度”。
> 这样每一步因果都可在演练中看清，也方便制造“超期未触发 → 再触发判跳过”的场景。
> 页面每 5 秒静默刷新一次。

### 丢回执 + 超期 + 查回的完整故事

```
窗口内触发 ──► cluster.db INSERT Job 并 COMMIT
             同事务消费一次性故障开关
             调度端收到 ReceiptLost（拿不到 job_id），班次仍 WAITING/pending=1
推进时钟 > 3 分钟并触发 ──► 班次 SKIPPED/LOST_RECEIPT_EXPIRED（pending 仍保留）
点“查回集群 Job” ──► SELECT ... WHERE idempotency_key=? 命中原始行
                  班次改 CREATED/job_source=LOOKUP/recovered_after_skip=1
```

即使控制库的“跳过”判定已经发生，集群里的原始 Job 行与全部审计事件都不会被删除。

---

## 4. HTTP API 一览

| 方法 & 路径 | 作用 |
| --- | --- |
| `GET /` | 首页，**服务端直出启动核对面板**（不依赖 JS 也能看到两库状态与原因） |
| `GET /api/boot` | 双库启动核对报告（模式 `ready/pairable/blocked`、两侧文件/结构/演练号/行数、中文原因与建议、启动备注）；别名 `/api/boot-check`、`/api/drill/boot`、`/api/pair/status` |
| `GET /api/state` | 页面所需全部状态（含 `boot` 与 `pair_ready`；blocked 时其他列表降级为空，接口仍 200） |
| `GET /api/health` | 进程健康检查：恒 `ok:true`/200 以兼容 Compose healthcheck；额外给 `pair_ready/mode/reason_code/drill_id` |
| `GET /api/cluster/jobs?repo_id=` | **直接读集群库**，核对集群原始 Job（未配对时返回空列表 + `boot`） |
| `POST /api/drill/pair` | 值班员确认配对：仅当两库“结构完整且都无号”时，生成同一新演练号原地写入两库；别名 `/api/pair`、`/api/pair/confirm` |
| `POST /api/drill/reset` | 删除并重建两个 SQLite 库为**同号的一对新库**，回到 10:00 初始演练；blocked 状态下也允许的恢复入口（别名 `/api/reset`） |
| `POST /api/clock/advance` | body `{"seconds": 60}`，只允许正整数（≤86400）；未配对 `409 pair_not_ready` |
| `POST /api/scheduler/run` | body 可选 `{"repo_id":"repo-alpha"}`；不传 = 全部库；未配对 `409` |
| `POST /api/jobs/<job_id>/finish` | body 可选 `{"result":"SUCCEEDED"}`；未配对 `409` |
| `POST /api/faults/lost-receipt` | `{"repo_id":"...","armed":true}`；未配对 `409` |
| `POST /api/shifts/<id>/lookup` | 按幂等键从集群查回单个班的原 Job；未配对 `409` |
| `POST /api/reconcile` | 一键查回所有 `pending_lost_receipt=1` 的班；未配对 `409` |

> **写闸门**：除 `/api/drill/pair`、`/api/drill/reset` 等恢复接口外，所有 `/api/*` POST
> 都经 `before_request` 兜底核对，并在 Engine 内持有跨进程共享协调锁期间再次体检后才执行；
> 双库不配对时统一返回
> `409 {"ok":false,"error":"pair_not_ready","message":…,"boot":{…}}`。
> 锁忙返回 `503 coord_busy`。

### 用 curl 走一遍两条关键路径

```bash
B=http://127.0.0.1:8000
curl -X POST $B/api/drill/reset

# 路径 A：前班占用 → 超期跳过
curl -X POST $B/api/scheduler/run -H 'Content-Type: application/json' -d '{"repo_id":"repo-alpha"}'
# 从 /api/state 取第 1 班 cluster_job_id 记为 J1
curl -X POST $B/api/clock/advance -H 'Content-Type: application/json' -d '{"seconds":600}'
curl -X POST $B/api/scheduler/run  -H 'Content-Type: application/json' -d '{"repo_id":"repo-alpha"}'
curl -X POST $B/api/clock/advance -H 'Content-Type: application/json' -d '{"seconds":240}'
curl -X POST $B/api/scheduler/run  -H 'Content-Type: application/json' -d '{"repo_id":"repo-alpha"}'
# 第 2 班此时 SKIPPED/BUSY_TIMEOUT；结束 J1 后再推进可继续后面的班

# 路径 B：丢回执 → 补跑到期 → 查回原 Job
# 先结束路径 A 里仍在运行的 J1（用上面 /api/state 查到的 cluster_job_id）
curl -X POST $B/api/jobs/<J1_ID>/finish -H 'Content-Type: application/json' -d '{}'
curl -X POST $B/api/clock/advance -H 'Content-Type: application/json' -d '{"seconds":360}'  # 到 10:20
curl -X POST $B/api/faults/lost-receipt -H 'Content-Type: application/json' \
     -d '{"repo_id":"repo-alpha","armed":true}'
curl -X POST $B/api/scheduler/run -H 'Content-Type: application/json' -d '{"repo_id":"repo-alpha"}'
curl -X POST $B/api/clock/advance -H 'Content-Type: application/json' -d '{"seconds":240}'
curl -X POST $B/api/scheduler/run -H 'Content-Type: application/json' -d '{"repo_id":"repo-alpha"}'
# 从 /api/state 取第 3 班 id：SKIPPED + LOST_RECEIPT_EXPIRED + pending_lost_receipt=1
curl -X POST $B/api/shifts/<SHIFT_DB_ID>/lookup
curl "$B/api/cluster/jobs?repo_id=repo-alpha"   # 集群原始行始终都在
```

---

## 5. 目录结构

```
/workspace
├── Dockerfile                 # python:3.11-slim + gunicorn --preload -w4，非 root，HEALTHCHECK
├── docker-compose.yml         # web:8000 + 命名卷 drill-data:/data
├── requirements.txt           # Flask 3.x、gunicorn 23+
├── app/
│   ├── config.py              # 600s/180s 规则、锚点 2026-11-26 10:00 +08、DATA_DIR
│   ├── timeutil.py            # UTC+8 模拟时间格式化
│   ├── coord.py               # 跨线程/跨进程协调锁（进程内读写锁 + flock，共享/排他）
│   ├── pairing.py             # 启动体检、演练号裁决、marker 崩溃恢复、配对/重置原语
│   ├── cluster.py             # 模拟集群 cluster.db：Job CRUD、占用约束、一次性丢回执
│   ├── store.py               # 控制库 drill.db schema/连接/事件
│   ├── engine.py              # 班次状态机、调度轮、查回、重置/配对、写闸门、state 组装
│   ├── web.py                 # Flask 工厂 + 页面 + JSON API + 409 写闸门/错误处理
│   ├── templates/index.html   # 演练台页面（含服务端直出的启动核对面板）
│   └── static/{styles.css,app.js}
├── tests/test_drill.py        # 原有 12 项状态机/并发竞争/重启测试（保持全绿）
├── tests/test_pairing.py      # 新增 22 项核对/错挂/配对/崩溃恢复/交错/Web 测试
└── scripts/
    ├── e2e_check.py           # 原有 18 项 HTTP 端到端核验
    └── boot_pair_check.py     # 新增 38 项真机：错挂/旧卷配对/中断+SIGKILL 混沌
```

运行期 `DATA_DIR` 还会出现两个隐藏协调文件（不影响挂载/备份，勿手动删锁文件）：
`.drill-coord.lock`（flock 锁文件，只创建不删除）、
`.drill-pair.json`（配对/重置/首启的崩溃意图 marker，完成后清除；异常时可能留下
`.conflict-*` / `.corrupt` 现场文件）。

---

## 6. 启动核对与双库配对机制（换卷需求的实现）

> 对应需求：换数据卷后值班员要知道两份库能否一起用；首页启动核对；空卷首启/正常重置
> 两库写同一新演练号；缺库/异号/只有一库有号时说明原因并拒绝演练写、保留原文件；
> 两份完整无号旧库可网页确认配对、原地补号并保留班次和 Job；配对/重置与其他写交错或
> 中途重启时，演练写只能落到完整配好的一对库上。

### 6.1 演练号与只读体检

- 演练号规范键为 `drill_id`：控制库在 `meta`、集群库在 `cluster_meta`，值形如
  `DRILL-YYYYmmdd-HHMMSS-<8hex>`。读取时也识别 `drill_no / drill_number / drill_code`
  等常见别名（只识别、不主动写），便于发现外部写入的编号。
- `app/pairing.py::inspect_pair()` 对每个文件用 `file:<abs>?mode=ro` **只读**打开
  （绝不 `sqlite3.connect(path)` 读写式打开，避免“体检即建空库”），依次检查：
  1. 文件状态：`missing / directory`（Docker 把缺失文件挂成目录的经典坑）/
     `empty_file / not_sqlite / corrupt / ok`（含 `PRAGMA quick_check`）；
  2. 结构完整性：当前版本读写路径依赖的表与关键列是否齐全
     （控制库 5 张表、集群库 `jobs`+`cluster_meta`）；
  3. 演练号与存量行数（班次/事件/Job/RUNNING）。
- 裁决矩阵（`_decide()`）：

| 观察到的状态 | `mode` / `reason_code` | 演练写 | 页面动作 |
| --- | --- | --- | --- |
| 两库结构完整且号相同 | `ready / paired` | 放行 | 显示共同演练号 |
| 两个主文件都不存在（仅**启动时**） | 自动 bootstrap → `ready` | 放行 | 备注“空卷首次启动，已写同号” |
| 两份结构完整、都无号 | `pairable / both_unidentified` | 拒绝 | 显示“确认配对”按钮 |
| 两库都有号但不同 | `blocked / id_mismatch` | 409 | 解释错挂了另一对库 |
| 只有一库有号 | `blocked / one_sided_id` | 409 | 不猜号、不自动补 |
| 缺一个库 | `blocked / missing_one_db` | 409 | 指明缺失路径与挂载建议 |
| 路径是目录/0 字节/非 SQLite/损坏 | `blocked / db_file_unusable` | 409 | 区分成因 |
| 表/列缺失 | `blocked / schema_incomplete` | 409 | 列出缺失项，不允许配对 |
| 运行期间两个库同时消失 | `blocked / missing_both_db` | 409 | 不静默开新库（可能是卷被卸载） |

`/api/state` 在非 `ready` 时返回降级结构（各列表为空、`sim_now_ts=null`）并始终带完整
`boot` 报告，因此首页不会因为查询缺失表而 500。

### 6.2 写闸门与跨进程协调（`app/coord.py`）

- 协调锁文件固定为 `DATA_DIR/.drill-coord.lock`，**只创建、永不删除**（删锁文件会让
  不同进程锁到不同 inode 而失效）。
- `CoordLock` = 进程内“写者优先读写锁” + 跨进程 `flock`：
  - 普通演练写与 `state()` 读拿 `read()`（进程内读锁 + `LOCK_SH`，可并发，保留原有
    SQLite 事务并发模型与全部并发测试）；
  - 配对 / 重置 / 启动恢复拿 `write()`（进程内写锁 + `LOCK_EX`，与所有 read 互斥）；
  - 等待带 25s 超时，超时返回 `503 coord_busy`；进程被 `SIGKILL` 时 fd 关闭，
    flock 由内核自动释放，不会留死锁。
- `Engine.guarded_write()` 在**持有 read 锁期间**重新体检，非 `ready` 直接抛
  `PairNotReady`。所有演练写方法（advance / run_scheduling / finish_job / set_fault /
  lookup / reconcile）都包了这道闸；`web.before_request` 还对所有 `/api/*` POST
  （配对、重置等恢复路径除外）做了一道集中兜底。
- 因为“体检 + 整个写事务区间”都持 read 锁，而重置/配对必须拿 write 锁，
  所以不存在“检查时配对、写入时已被删库/换号”的 TOCTOU 窗口：
  **任何演练写落库的瞬间，这一对库必定是完整且同号的。**

### 6.3 配对、重置与中途重启（marker 前滚）

跨两个 SQLite 文件没有分布式事务，因此用“意图 marker + 幂等前滚”保证崩溃安全。
`DATA_DIR/.drill-pair.json` 用“临时文件 + fsync + `os.replace` + 目录 fsync”原子落盘，
先记录 `{op, drill_id}`，再动数据库：

- **空卷首启 `bootstrap`**：写 marker → 建两库 schema 并写同一个新号 → 清 marker。
  中途死掉，重启见到 `op=bootstrap`：缺的库补建、无号的完整库补号、已是该号的跳过、
  出现异号则不覆盖并保持 blocked。
- **值班员配对 `pair`**：仅当裁决为 `pairable` 才执行：生成新号 + 写 `op=pair` marker →
  分别向两库幂等补写 `drill_id` → 幂等 `CREATE … IF NOT EXISTS` 补 schema → 清 marker。
  只改/增 `drill_id` 等元数据，不删表不删行，班次、事件、Job、模拟时钟全部原地保留。
  若“写完控制库、没写集群库”时被杀，重启按 marker 把另一库补齐 → `ready`；
  若遇到异号冲突，**绝不覆盖异号库**，把 marker 改名为 `.conflict-*` 保留现场并保持 blocked。
- **重置 `reset`**：写 `op=reset` marker → 删 6 个文件（两库及 `-wal/-shm`）→
  建一对同号新库 → 清 marker。中途被杀，重启按已授权的 reset 意图删干净再重建，
  必定收敛成同号 `ready`。若某个路径是 Docker 错挂出来的**目录**，不递归删除挂载点，
  返回 `path_is_directory` 中文指引。
- 没有 marker 的“只有一库有号”被视为真实错挂，**不会**自动补号，严格按需求停用并说明。

`gunicorn --preload` 下 `create_app()` 在 master 执行一次 `startup()`，fork 前完成恢复；
不用 `--preload` 时，多个 worker 的 `startup()` 由同一把 flock 串行化。

### 6.4 首页交互（`templates/index.html` + `static/app.js`）

- 顶部“启动核对”面板由 Jinja **服务端直出**首屏（`curl /` 也能直接看到两库中文状态、
  路径、编号与原因），随后 `app.js` 每 5s 随 `/api/state.boot` 动态刷新。
- `pairable` 时显示“🔗 确认配对（原地补同一个演练号）”，有二次确认弹窗；
- `blocked` 时所有 `.drill-write-btn` 置 `disabled`（键盘也不可点），并保留
  “重新检测 / 重置两库”；即使绕过页面直接打 API，仍由服务端 409 兜底，
  前端会用 409 体里的 `boot` 立刻重绘红色面板并 toast 原因。

---

## 7. 实测结果（交付前已执行）

实测环境：本沙箱 Debian、Python 3.11.2、SQLite 3.40.1、Node v22.23.4；
宿主机没有 pip/Flask（PEP 668 且无 root），本次用 get-pip 引导后把
Flask 3.1.3、gunicorn 27.0.1、requests 2.34.2、pyflakes 装到独立目录 `/tmp/pylibs`，
并以 `PYTHONPATH=/tmp/pylibs:/workspace` 运行；jsdom 装在 `/tmp/jsharness`。
下列 7.1–7.3 的原有测试本次**全部重新执行通过**，7.6–7.8 为换卷需求新增的实测。

> 一键复跑：
> `PYTHONPATH=/tmp/pylibs:. python3 -m unittest tests.test_drill tests.test_pairing`
> 与 `PYTHONPATH=/tmp/pylibs:. python3 scripts/boot_pair_check.py`。

### 7.1 原有核心测试：12/12 通过

```
$ PYTHONPATH=/tmp/pylibs:/workspace python3 -m unittest tests.test_drill -v
test_shifts_generated_and_clock_persists ... ok
test_happy_path_one_job_per_shift ... ok
test_different_repos_can_run_in_parallel ... ok
test_wait_previous_then_create_within_window ... ok
test_create_allowed_one_second_before_deadline ... ok
test_busy_until_full_3min_then_skip ... ok
test_idle_trigger_after_deadline_skips_window_expired ... ok
test_lost_then_idempotent_retry_within_window ... ok
test_lost_expire_then_lookup_after_restart ... ok
test_parallel_scheduler_same_shift_creates_one_job ... ok      # 24 线程并发同一轮调度
test_cluster_occupancy_hard_constraint_race ... ok             # 20 线程抢同库 RUNNING 名额
test_same_idempotency_key_race_single_row ... ok
----------------------------------------------------------------------
Ran 12 tests in 1.796s — OK
```

其中：20 个不同幂等键并发建同库 Job，恰好 1 个成功、19 个收到 `RepoOccupied`；
12 个同幂等键并发只产生 1 行 Job；丢回执 + 超期 + 查回后**新建第二个 Engine
指向同一批文件**，时钟（`T0+240`）与 `CREATED/LOOKUP` 状态都在。

### 7.2 原有 HTTP 端到端：18/18 通过（gunicorn `--preload --workers 4`）

按 Docker 的同一 WSGI 入口和多 worker 模型在 `127.0.0.1:8765` 实跑
（全新 `DATA_DIR=/tmp/drill-e2e2`），关键输出：

```
[PASS] 12 个并发调度请求全部成功 -- ok=12/12
[PASS] 并发后 beta 第 1 班只建出 1 个 Job -- jobs=['job-c9109bd55b6c']
[PASS] alpha 10:00 班正常创建 -- job-0813873e4659
[PASS] 10:10 班等待前班 -- bucket=blocked blocked=job-0813873e4659
[PASS] 前班一直运行、满 3 分钟后本班跳过 -- SKIPPED/BUSY_TIMEOUT
[PASS] 调度端收到一次回执丢失
[PASS] 丢回执后班次保持 WAITING 且 pending=1
[PASS] 集群侧实际已创建出运行中的 Job（调度端不知道 ID） -- job-4b86be442476
[PASS] 丢回执故障仅生效一次后自动撤防
[PASS] 补跑也到期后标记跳过且保留丢回执线索 -- SKIPPED/LOST_RECEIPT_EXPIRED/pending=1
[PASS] 查回 ... job_id == 集群原 Job job-4b86be442476, was_skipped=True
[PASS] 查回后 ... CREATED / LOOKUP / recovered_after_skip=1
[PASS] 直接读 cluster.db 能查到原 Job 行
       -- ('job-4b86be442476','RUNNING','backup-verify:repo-alpha:1795659600')
[PASS] 10:30 班被查回的运行中 Job 挡住
[PASS] 前班结束后在 3 分钟窗口内补建成功 -- job-d0e04d130471
共 18 项检查，失败 0 项 — ALL E2E CHECKS PASSED
```

### 7.3 重启后接着演练：通过

对 4-worker gunicorn 发 SIGTERM 停服、用**同一 DATA_DIR** 重新启动后：

```
[PASS] 重启后时钟/跳过班/查回班全部保留: 1795660320 {... 'created':4,'skipped':1 ...}
[PASS] 重启后可继续推进时钟并正确调度（新班被运行中前班挡住）
[PASS] cluster.db 中查回的原始 Job 重启后仍在，alpha 共 3 个 Job
```

### 7.4 页面渲染：jsdom 23 项断言通过

用 jsdom 加载真实 `index.html/app.js`，喂入真实 `/api/state` 以及人为构造的
“等待前班 / 窗口已过 / 回执丢失 / 超期跳过後查回 / 未到点”全分支状态：
时钟、2 张库卡片、班次表、集群 Job 表、事件流、丢失横幅、12 类关键文案、
筛选切换和全部按钮处理函数均无 JS 运行时错误。`node --check app.js` 也通过。

### 7.5 Docker 制品的核对

- `docker-compose.yml` 已用 PyYAML 解析：服务 `web` 构建 `.`、`8000:8000`、
  命名卷 `drill-data:/data`、`restart: unless-stopped`、healthcheck 齐全。
- Dockerfile 的 healthcheck 单行 Python 已在本机用等价 URL 实跑通过。
- 容器启动命令所用的 `app.web:app` 已用**完全相同的 gunicorn 参数**（含 `--preload -w4`）
  实测通过；容器内仅路径/端口不同（`DATA_DIR=/data`、绑定 `0.0.0.0:8000`）。

### 7.6 新增配对专项单测：22/22 通过（合计 34/34）

新增 `tests/test_pairing.py`，与原 12 项合并连跑多轮无 flake：

```
$ PYTHONPATH=/tmp/pylibs:/workspace python3 -m unittest tests.test_drill tests.test_pairing
..................................................................
Ran 34 tests in 8.5s — OK
```

覆盖：空卷首启同号；重置换号且两库同号、blocked 下 reset 可恢复；
异号/缺控制库/缺集群库/只有一库有号/目录挂载/垃圾文件六类错挂均 blocked，
且 7 个写方法全部抛 `PairNotReady`、**两库 sha256 与 sim_now 不变**；
无号旧卷配对后班次/已建关联/Job/模拟时钟全保留、重启仍配对；
缺 `shifts` 表的不完整库不允许配对；
半配对 marker / 半重置 marker / 半首启 marker 三种“写到一半被杀”的重启前滚；
无 marker 的真实单号状态保持 blocked；
8 写线程 × 6 轮与 reset 交错无异常且终态同号；
6 线程“配对前全被拒、配对后写成功”；4 个并发 pair 恰好 1 个成功；
Flask test_client 的 SSR 文案、409 体与 `/api/drill/pair` 全链路。

### 7.7 真机自测：错挂一库 / 旧卷配对 / 中断重启，38/38 通过

`scripts/boot_pair_check.py` 用与 Docker 完全相同的
`gunicorn --preload --workers 4` 起停真实 HTTP 服务（本次实跑输出摘要）：

```
场景1 错挂一库：异号裁决、/ 与 /api/boot 文案、4 个写接口 409、
               写后 drill.db/cluster.db sha256 不变、挂回同对库重启 ready、
               再删 cluster.db -> missing_one_db + 调度 409        （15/15 PASS）
场景2 旧卷配对：pairable + 网页配对入口；4 并发配对恰好 1×200/3×409；
               两库同号；16 个班次、CREATED 关联、时钟 T0+600、Job 全保留；
               配对后可调度；硬重启后仍同号、Job 仍在               （11/11 PASS）
场景3 中断重启：半 pair+marker 自动补号且 Job 保留；
               半 reset+marker 自动重建同号空库；
               6 加载线程 + reset/调度/推进 交错中 4 轮 SIGKILL 整个进程组，
               每轮重启后 health=ready 且两库号逐轮一致；
               终态 reset + 调度创建成功                            （12/12 PASS）
共 38 项检查，失败 0 项 — ALL BOOT/PAIR CHECKS PASSED
```

其中混沌 4 轮观察到的共同演练号逐轮为
`…ea404552 → …a9a27f1d → …f336723a → …fbf6205a`（reset 在杀前生效），
每轮 SIGKILL 后都由 startup marker/体检收敛为同号 ready。
另外原 `scripts/e2e_check.py` 18/18 在改动后的代码上对 4-worker gunicorn 复跑通过。
`python -m app.web` 开发入口也实测 `/api/health`、`/api/boot`、`/` 均正常，
启动日志含：

```
[boot-check] mode=ready reason=paired drill_id=DRILL-... control=ok/schema=True \
cluster=ok/schema=True data_dir=/tmp/drill-dev | 空数据卷首次启动：…同一个新演练号 …
```

### 7.8 前端 jsdom：新增启动核对 25/25 断言通过

用 jsdom 加载**真实服务端渲染后的 `index.html` + 真实 `app.js`**，喂入由真实
`Engine.state()` 生成的 ready / id_mismatch(blocked) / pairable 三份固件：
三种面板模式与徽章文案、共同演练号、两张侧库卡片、ready 时 8 个写按钮可用、
blocked 时 8 个写按钮全禁用且 body 有 `pair-blocked`、不显示配对按钮、
提供重置入口、409 响应即时重绘红色面板并弹 toast、pairable 时配对按钮存在且
调用 `POST /api/drill/pair {confirm:true}`，全部无 JS 运行时错误。
`node --check app/static/app.js` 通过，`pyflakes app tests scripts` 干净。

> 说明：7.4 记录的“原始 23 项 jsdom 全分支”是基线交付时的专项脚本（未入库），
> 本次我没有原样重跑那个临时脚本；本次对改动后的 app.js 执行的是 7.8 的新 25 项断言，
> 且 ready 真实数据下仓库卡片/班次表等主渲染路径无运行时错误。

---

## 8. 余项与已知限制（如实说明）

1. **本沙箱没有安装/运行 Docker（也无 Podman/nerdctl，无 `/var/run/docker.sock`）**，
   因此我仍无法在这里字面执行 `docker compose up --build`。已做到的最大等价验证是：
   用相同的 Python 3.11 依赖与**完全相同的 gunicorn 多 worker 启动行**
   （`--preload --workers 4`）跑通原 18 项 HTTP 核验、新 38 项换卷/中断真机检查
   （含对整个 gunicorn 进程组的 4 轮 SIGKILL），并用 `python -m app.web` 验证开发入口。
   `docker-compose.yml` 本次未改动，仍是 `build: .` + `drill-data:/data` + healthcheck；
   新增的 `app/coord.py`、`app/pairing.py` 都在 `COPY app ./app` 范围内，无需改 Dockerfile。
   交付到有 Docker 的环境后 `docker compose up --build` 应为一条命令成功；
   若构建有网络镜像问题可改用国内 pip 源。
2. **health 刻意恒为 HTTP 200 / `ok:true`**，只在 JSON 里给 `pair_ready:false`：
   这样 Compose healthcheck 与等待脚本不会因“错挂数据卷”把容器判成进程不健康，
   真正的停用信号在首页面板、`/api/boot` 与写接口的 409 上。若希望错配时容器直接
   unhealthy，可把 Compose/Dockerfile healthcheck 改成校验 JSON 的 `pair_ready`。
3. **自动补号只对“本系统自己写下的 marker”负责**：无 marker 的“只有一库有号”按题目
   要求保持 blocked，不会猜测性配对；跨两个 SQLite 文件没有真正的原子事务，
   本方案用“原子 marker + flock + 幂等前滚”达到崩溃后必定收敛为完整一对，
   但不是两阶段提交。
4. **“结构完整”按当前版本所需表/关键列严格判定**；缺表少列的库不会进入可配对状态，
   也不会自动做列级迁移（只在配对时幂等 `CREATE … IF NOT EXISTS` 补缺失的整表/索引）。
5. 这是**演练/教学工具**：没有登录鉴权、没有多用户权限隔离，定位为本机或可信内网使用。
6. 时钟是**手动推进的模拟时钟**，没有挂真实定时器；这是刻意设计（保证演练步骤确定、
   可重复、可测试），不是缺陷。需要“自动播片”时可后续加一个按固定间隔调用 advance+run 的开关。
7. 并发正确性底层仍依赖 SQLite 写锁与两条约束；新增的协调锁只用于配对/重置与写闸门，
   普通调度轮继续由控制库 `BEGIN IMMEDIATE` 全局串行化。对演练规模绰绰有余，
   但不应外推为生产级分布式调度。
8. “重置演练”会删除两个 SQLite 文件（页面上有二次确认，且 blocked 面板也提供该恢复入口）；
   正常 `restart/down/up` 不删卷，只有 `docker compose down -v` 或手动调 reset 才会清空。
   新增的 `.drill-coord.lock` 与 `.drill-pair.json` 是 `DATA_DIR` 内的隐藏协调文件，
   备份卷时可一起保留（锁文件为空也无妨），不要在服务运行时手动删除锁文件。
9. 未做真实浏览器截图像素级验收（环境无 Chromium），已用 jsdom 25 项断言 + 服务端直出
   HTML 文本核对替代；CSS 为手写无外部 CDN，离线可用。
