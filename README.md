# 门店订单合库台（Flask + SQLite）

门店停用独立 SQLite 订单库后，用本应用把各门店的分库（仅含**订单**、**明细**两张表）合入中心库，
客服仍可凭 **门店编码 + 原单号** 查到历史订单。

本轮关键演进：合库拆成**并发只读校验**与**按登记顺序串行入库**两个阶段——
**大分库校验再久也不阻塞中心开单**（中心单在校验完成前即可入库）；
各分库仍严格按合库任务的登记顺序（批次 #id）入库，即使后交的分库先通过校验也不插队；
前一批失败后自动继续处理下一批；单号以实际入库先后为准（中心单先用原单号，后迁入的重号旧单按原规则换号）；
数据卷持久化，重启后继续处理排队/中断批次，已入库批次的单号对照与统计原样保留。

## 需求与实现对照

| 需求 | 实现 |
| --- | --- |
| Flask 合库页，上传只含订单/明细两张表的分库 | `app/routes.py` 上传页；`app/services.py::inspect_branch` 只读打开分库，严格校验表数量、必需列、重复单号、孤儿明细 |
| 大分库慢校验不挡中心开单，中心单可在校验完成前入库 | `app/pipeline.py` 校验线程池（`MERGE_VALIDATE_WORKERS`，默认 2）并发执行只读校验；中心开单走独立的 `app/queue.py` FIFO 短事务通道，两通道互不等待；首页上传表单提供“🐢 模拟慢校验”勾选（`SLOW_VALIDATE_SECONDS`，Compose 默认 8s），用于在网页上稳定演示 |
| 各分库按合库任务登记顺序入库，后交先过校验也不插队 | 批次状态机 `queued→validating→validated→merging→succeeded/failed`；唯一协调线程始终取 `MIN(id)` 的最早未终态批次，仅当它 `validated` 才在单事务内入库；`merge_wait_ms` 记录顺序等待 |
| 前一批失败后继续下一批 | 校验失败/入库失败都只把**该批次**置 `failed`（事务回滚），协调器循环立即处理下一批；`tests/test_pipeline.py` 与 `scripts/selftest.py` 均有断言 |
| 单号以实际入库先后为准；中心单先用原单号，迁入旧单按原规则换号 | 合库事务 `BEGIN IMMEDIATE` 后快照中心全部 `order_no`；中心单（网页显式号或 `C+日期+序列`）先提交即保有原号；重号旧单换 `原单号-门店编码`（撞号追加 `-2/-3`），全部写 `number_mappings` |
| 重启（原数据卷）后继续排队/合库中断批次，已入库批次保留对照与统计 | 批次状态全部持久化；启动时把 `validating/validated/merging` 及旧版 `processing` 重置为 `queued` 重跑（合库单事务 + 成功状态同事务提交，重跑安全）；`scripts/restart_check.py` 真实 SIGKILL 进程组 + 同卷三次启停，24 项断言 |
| 只给与中心订单重号的旧单换号，明细随原单迁入 | `services._apply_merge_transaction`：不重号保留原号；重号换号；明细按 `order_no` 跟随 |
| 有明细找不到原单时，订单/明细/单号对照均不生效 | 孤儿明细校验 + 单个 `BEGIN IMMEDIATE` 事务；失败整体 `ROLLBACK`，批次标记 `failed`（`OrphanDetailError`） |
| 开单可排队、页面显示实际等待时长 | 开单任务持久化在 `jobs` 表，记录 `enqueued/started/finished` 毫秒与 `queue_wait_ms/process_ms/total_wait_ms`；`templates/job.html` + `static/app.js` 实时计时 |
| 同一门店重传同一文件返回首次单号对照 | `merge_batches` 上 `UNIQUE(store_code, file_sha256)`；上传先算 SHA-256 命中即 302 回首次批次（`?reused=1`），并处理并发竞态 |
| Docker Compose 启动 + 从原网页演示慢校验开单 | `Dockerfile`（与自测同一 gunicorn 入口）、`docker-compose.yml`（`./data` 卷、双车道环境变量、健康检查）、`scripts/web_demo.py`（对运行中的 Compose 服务走完整网页表单流程，16 项断言）、`samples/` 三个样例库 |
| 交付前自测同号、校验失败、重启 | `tests/`（19 个 pytest）、`scripts/selftest.py`（真实 gunicorn 40 项 E2E）、`scripts/restart_check.py`（kill/重启 24 项）、`scripts/web_demo.py`（网页演示 18 项）、`scripts/smoke_demo.py`（样例冒烟） |

## 两阶段流水线示意

```
浏览器上传 ──► 保存文件 + SHA-256 + merge_batches(queued, 登记顺序=id)
                      │
                      ▼
        校验线程池（可并发、可乱序）
   inspect_branch 只读校验（慢：大库读取 / 演示延迟）
        │ 通过                         │ 失败
        ▼                              ▼
  merge_batches(validated)       merge_batches(failed)  ◄── 终态，协调器跳过
        │
        ▼  入库协调线程：只取 id 最小的未终态批次
   等待更早批次终态（成功/失败均可）
        ▼
   merge_batches(merging)
   BEGIN IMMEDIATE 单事务：订单 → 明细 → 对照 → 批次统计/成功状态
        │ 成功 COMMIT                    │ 异常 ROLLBACK + failed
        ▼                                ▼
   succeeded（对照/统计永久保留）      failed（后续批次继续）

中心开单表单 ──► jobs(create_order, queued) ──► 独立开单 worker 短事务提交
                （与校验阶段完全不互斥；仅在合库大事务写锁瞬间按 busy_timeout 排队）
```

## 目录结构

```
.
├── app/
│   ├── __init__.py        # 应用工厂：开单队列 + 合库流水线装配
│   ├── config.py          # 环境变量配置（含校验并发、慢校验演示秒数）
│   ├── db.py              # SQLite 连接（WAL / busy_timeout）、建表与旧库列迁移
│   ├── schema.sql         # 中心库表结构（批次六态 + 阶段计时列）
│   ├── queue.py           # 开单持久化任务队列（单 worker FIFO、等待计时、重启恢复）
│   ├── pipeline.py        # 【新】合库两阶段流水线：校验线程池 + 顺序入库协调器 + 恢复
│   ├── services.py        # 分库校验、原子合库、换号、中心开单、查单
│   ├── samplegen.py       # 演示/压测分库生成器
│   ├── seed.py            # Compose 首次启动的中心演示单
│   ├── routes.py          # 页面与 JSON API
│   ├── templates/         # 中文页面（合库/批次阶段时间线/查单/开单/任务/订单）
│   └── static/            # 样式与轮询/明细编辑器脚本
├── samples/               # 3 个随仓库分发的演示分库 + 演示脚本说明
├── scripts/
│   ├── make_samples.py    # 重新生成样例 / 压测分库
│   ├── selftest.py        # E2E 自测（自动拉起 gunicorn，40 项断言）
│   ├── restart_check.py   # 【新】SIGKILL + 同卷重启恢复实测（24 项断言）
│   ├── web_demo.py        # 【新】对 Compose 服务跑“慢校验时网页开单”演示
│   └── smoke_demo.py      # 提交样例 + SEED_DEMO 演示路径冒烟
├── tests/                 # pytest（19 项，含 test_pipeline.py 新语义）
├── Dockerfile
├── docker-compose.yml
├── requirements.txt       # 运行依赖（Flask、gunicorn）
├── requirements-dev.txt   # 自测额外依赖（pytest、requests、PyYAML、ruff 可选）
├── run.py                 # 本地开发入口（Flask 服务器）
└── wsgi.py                # Gunicorn 入口（容器使用）
```

## 方式一：Docker Compose（推荐）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

- 中心库与上传原件持久化在宿主机 `./data`（卷挂载 `/app/data`）；
- 首次启动 `SEED_DEMO=1` 写入两张中心演示单 `SO-1001`、`SO-1002`（入库在先）；
- 容器以 `gunicorn -w 1 -k gthread --threads 8` 运行，进程内同时跑：
  开单 FIFO worker、合库校验线程池（2）、合库顺序入库协调线程；
  **不要把 `WEB_CONCURRENCY` 调到 >1**（登记顺序与单进程语义依赖单进程）；
- 停止：`docker compose down`（数据保留在 `./data`）；重启：`docker compose restart`
  或 `docker compose up -d`（同一数据卷，未完成批次自动续跑）；如需重置删除 `./data`。

### 网页演示：慢校验时开单（本轮主线）

1. 首页门店编码填 `ST01`，勾选 **“🐢 演示慢校验（本批校验阶段额外等待约 8 秒）”**，
   上传 `samples/branch_store_01.db` → 批次页可见状态依次为
   `已登记·待校验 → 校验中（② 只读校验计时）`；
2. **不要等批次完成**，打开“中心开单”页提交一张订单（可填显式单号如 `WEB-DEMO-1`）：
   任务页 1–2 秒内即显示“已完成”，实测等待仅几毫秒——此时 ST01 批次仍在“校验中”；
3. 回到首页/批次页，不勾选慢校验再上传 `samples/branch_store_02.db`（ST02）：
   批次 #2 会先变成“校验通过·等登记顺序”，但必须等 #1 入库后才进入“按序入库中”
   （批次页时间线③显示顺序等待约 8 秒）；
4. #1 完成后：ST01 21 单迁入、1 张换号（`SO-1001 → SO-1001-ST01`）；
   #2 随后完成：ST02 16 单、换号 1（`SO-1002 → SO-1002-ST02`）；
5. 上传 `samples/branch_bad_orphan.db`（ST03）→ 批次失败、孤儿明细提示、查单 404；
   之后再传任意好批次（或重传样例）可见流水线继续处理；
6. 客服查单：`ST01 + SO-1001` → `SO-1001-ST01`，明细 3 行。

命令行等价驱动（服务已在 8000 端口时）：

```bash
python scripts/web_demo.py --base-url http://127.0.0.1:8000
```

> 沙箱/无 Docker 环境可用与 Dockerfile 完全相同的入口等价启动：
> `CENTRAL_DB=./data/central.db UPLOAD_DIR=./data/uploads SEED_DEMO=1 SLOW_VALIDATE_SECONDS=8 \
>   gunicorn -w 1 -k gthread --threads 8 -b 0.0.0.0:8000 wsgi:app`

## 方式二：本地运行

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
# 可选：生成样例（仓库已附带 samples/*.db，跳过亦可）
python scripts/make_samples.py
# 带演示种子与慢校验默认值启动（与 Compose 等价）
SEED_DEMO=1 SLOW_VALIDATE_SECONDS=8 python run.py
# 打开 http://127.0.0.1:5000
```

生产式本地启动（与容器同一入口）：

```bash
CENTRAL_DB=./data/central.db UPLOAD_DIR=./data/uploads SEED_DEMO=1 \
  MERGE_VALIDATE_WORKERS=2 SLOW_VALIDATE_SECONDS=8 \
  gunicorn -w 1 -k gthread --threads 8 -b 0.0.0.0:8000 wsgi:app
```

### 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `CENTRAL_DB` | `data/central.db` | 中心 SQLite 库路径（数据卷内） |
| `UPLOAD_DIR` | `data/uploads` | 上传分库保存目录（重启后重新校验仍读原文件） |
| `MAX_UPLOAD_MB` | `64` | 上传大小上限 |
| `SEED_DEMO` | `0` | 启动时若中心库无 central 单则写入 SO-1001/SO-1002 演示单 |
| `RUN_QUEUE_WORKER` | `1` | 是否启动后台开单队列与合库流水线（测试可关，手动 `drain()`） |
| `ORDER_NO_PREFIX` | `C` | 自动中心单号前缀（`C + yyyymmdd + 6 位序列`） |
| `MERGE_VALIDATE_WORKERS` | `2` | 分库只读校验并发线程数；校验可乱序，入库顺序不受影响 |
| `SLOW_VALIDATE_SECONDS` | `8` | 网页勾选“模拟慢校验”时该批校验阶段额外等待秒数（演示/自测用） |
| `SECRET_KEY` | 内置开发值 | 生产请覆盖 |

## 分库文件约定

上传的分库必须是 SQLite，且**用户表恰好为两张**（`sqlite_` 内部表不计）：

- 订单表：默认识别 `orders`（兼容 `order`、`订单`）；必须有单号列 `order_no`
  （兼容 `order_number/order_sn/bill_no/单号` 等）；
- 明细表：默认识别 `order_items`（兼容 `order_item/items/order_details/明细`）；
  必须有关联原单号列 `order_no`；
- 可选列自动映射：门店、客户、电话、金额、状态、下单时间、备注，以及明细的行号/SKU/品名/数量/单价/金额。
  金额缺省时按 `数量×单价` 计算。

仓库样例使用标准列名，可作为制作分库的模板。

## 页面与 JSON API

| 方法/路径 | 说明 |
| --- | --- |
| `GET /` | 合库上传页（慢校验勾选 + 双车道/流水线阶段计数 + 最近批次） |
| `POST /merge/upload` | multipart 上传（`store_code`、`store_name`、`branch_file`、可选 `slow=1`），302 到批次页 |
| `GET /batches/<id>` | 批次阶段时间线、状态、统计、单号对照分页/搜索 |
| `GET /batches/<id>/status` | 批次状态 JSON（含各阶段毫秒计时，前端轮询） |
| `GET /lookup?store_code=&original_no=` | 客服查单页（含明细） |
| `GET /api/lookup?store_code=&original_no=` | 查单 JSON，未命中 404 |
| `GET /orders` / `GET /orders/new` / `POST /orders` | 中心订单列表 / 开单表单 / 提交入开单队列 |
| `GET /orders/<id>` | 订单详情（含对照信息与明细） |
| `GET /jobs/<uuid>` / `GET /jobs/<uuid>/status` | 开单任务页 / 状态与等待时长 JSON |
| `GET /api/queue` / `GET /api/health` | 开单队列计数 + 流水线阶段计数/存活；健康检查（两条通道存活位） |

## 并发与一致性设计要点

- 中心库启用 **WAL + `busy_timeout=60s`**；所有重写入经串行化执行：
  开单 worker 一次一个短事务，合库协调器一次一个 `BEGIN IMMEDIATE` 大事务。
  校验阶段只读**分库文件**、只对中心库做极短的批次状态更新，不持有中心写锁，
  因此慢校验期间开单毫秒级入库（实测 2–60ms）。
- **登记顺序**由 `merge_batches.id`（自增、即上传登记先后）唯一确定；
  协调器每轮取 `status NOT IN ('succeeded','failed')` 的最小 id：
  未到 `validated` 就等待，`validated` 才入库。校验线程池只负责把批次推进到
  `validated/failed`，不碰订单写入。
- 合库是单个原子事务：订单 → 明细 → 单号对照 → 批次成功统计同提交；
  任何异常 `ROLLBACK`，三类数据均不生效，批次落 `failed` 后协调器继续下一批。
- 重号判定集合在合库事务内快照中心全部 `order_no`，并把本批已分配号加入集合；
  中心单与更早提交的批次单号在先保留，后来的旧单换号。
- 状态持久化 + 重启恢复：残留 `validating/validated/merging`（及旧版 `processing`）
  启动重置为 `queued` 重新校验/入库；成功批次与对照已随事务提交，不受重启影响。
  旧版 `jobs` 中的 `merge` 任务不再由开单队列执行（新流水线是唯一合库执行器），
  残留旧 merge 任务会被标记为未知类型失败，其批次由流水线接管。
- 上传请求线程只做保存、哈希、批次行写入（短事务）与流水线登记，不执行校验/合库。

## 自测

```bash
pip install -r requirements-dev.txt

# 1) 单元/集成测试（19 项）：换号规则、孤儿回滚、重传幂等、并发入队、
#    乱序校验/顺序入库、失败续批、流水线重启恢复、慢校验不挡网页开单等
python -m pytest tests/

# 2) 端到端自测：自动用 gunicorn 拉起真实服务，40 项断言
#    （5s 慢窗口内 12 并发开单实测 4–60ms、乱序通过/顺序提交、同号换号链、
#     失败续批、3 万单合库、重传幂等、完整性）
python scripts/selftest.py

# 3) 重启恢复实测：SIGKILL 进程组 ×2 + 同一数据卷三次启停，24 项断言
#    （校验中断恢复、6 万单 merging 中被杀后重合、已入库对照/统计快照不变）
python scripts/restart_check.py

# 4) 对已运行的 Docker Compose 服务做网页演示驱动（16 项断言）
docker compose up --build &
python scripts/web_demo.py --base-url http://127.0.0.1:8000

# 5) 随仓库样例 + SEED_DEMO 演示路径冒烟
python scripts/smoke_demo.py
```

本轮真实执行结果与未完成项见 [`DELIVERY.md`](DELIVERY.md)。
