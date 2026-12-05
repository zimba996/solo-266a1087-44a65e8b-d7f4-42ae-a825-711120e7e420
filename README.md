# 门店订单合库台（Flask + SQLite）

门店停用独立 SQLite 订单库后，用本应用把各门店的分库（仅含**订单**、**明细**两张表）合入中心库，
客服仍可凭 **门店编码 + 原单号** 查到历史订单；合库与网页开单共用一条串行任务队列，
合库期间开单自动排队，任务页显示**实际等待时长**。

## 需求与实现对照

| 需求 | 实现 |
| --- | --- |
| Flask 合库页，上传只含订单/明细两张表的分库 | `app/routes.py` 上传页；`app/services.py::inspect_branch` 只读打开分库，严格校验表数量、必需列、重复单号 |
| 只给与中心订单重号的旧单换号，明细随原单迁入 | `services._apply_merge_transaction`：不重号保留原号；重号换为 `原单号-门店编码`（撞号追加 `-2`）；明细按 `order_no` 跟随 |
| 有明细找不到原单时，订单/明细/单号对照均不生效 | 孤儿明细校验 + 单个 `BEGIN IMMEDIATE` 事务；失败整体 `ROLLBACK`，批次标记 `failed`（`OrphanDetailError`） |
| 合库期间仍可网页开中心订单，开单可排队，页面显示实际等待时长 | `app/queue.py` 持久化任务队列 + 单 worker FIFO 串行；`jobs` 表记录 `enqueued/started/finished` 毫秒时间；`templates/job.html` + `static/app.js` 实时计时并展示最终等待 |
| 以入库先后判定重号 | 合库时以中心库已存在 `order_no` 集合为准；在先的中心单/更早批次保留单号，后来的旧单换号 |
| 同一门店重传同一文件返回首次单号对照 | `merge_batches` 上 `UNIQUE(store_code, file_sha256)`；上传先算 SHA-256 命中即 302 回首次批次（`?reused=1`），并处理并发竞态 |
| Docker Compose 可启动 + 演示样例 | `Dockerfile`、`docker-compose.yml`、`samples/branch_*.db`（含成功、重号、孤儿失败三类样例） |
| 自测并发开单、合库失败、重传 | `tests/`（15 个 pytest）、`scripts/selftest.py`（真实 gunicorn E2E 27 项断言）、`scripts/smoke_demo.py`（提交样例冒烟） |

## 目录结构

```
.
├── app/
│   ├── __init__.py        # 应用工厂、队列/种子装配
│   ├── config.py          # 环境变量配置
│   ├── db.py              # SQLite 连接（WAL / busy_timeout）与建表
│   ├── schema.sql         # 中心库表结构
│   ├── queue.py           # 持久化任务队列（单 worker、等待计时、重启恢复）
│   ├── services.py        # 分库校验、原子合库、换号、中心开单、查单
│   ├── samplegen.py       # 演示/压测分库生成器
│   ├── seed.py            # Compose 首次启动的中心演示单
│   ├── routes.py          # 页面与 JSON API
│   ├── templates/         # 中文页面（合库/批次/查单/开单/任务/订单）
│   └── static/            # 样式与轮询/明细编辑器脚本
├── samples/               # 随仓库分发的 3 个演示分库 + 说明
├── scripts/
│   ├── make_samples.py    # 重新生成样例 / 压测分库
│   ├── selftest.py        # 端到端自测（自动拉起 gunicorn）
│   └── smoke_demo.py      # 提交样例 + SEED_DEMO 演示路径冒烟
├── tests/                 # pytest 单元/集成测试
├── Dockerfile
├── docker-compose.yml
├── requirements.txt       # 运行依赖（Flask、gunicorn）
├── requirements-dev.txt    # 自测额外依赖（pytest、requests、PyYAML）
├── run.py                 # 本地开发入口（Flask 服务器）
└── wsgi.py                # Gunicorn 入口（容器使用）
```

## 方式一：Docker Compose（推荐）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

- 中心库与上传原件持久化在宿主机 `./data`（卷挂载 `/app/data`）；
- 首次启动 `SEED_DEMO=1` 会写入两张中心演示单 `SO-1001`、`SO-1002`（入库在先）；
- 容器以 `gunicorn -w 1 -k gthread --threads 8` 运行，后台队列线程在同一进程内串行处理任务
  （**不要把 `WEB_CONCURRENCY` 调到 >1**，队列的 FIFO 串行与等待语义依赖单进程）。

演示步骤见 [`samples/README.md`](samples/README.md)，最短路径：

1. 首页门店编码填 `ST01`，上传 `samples/branch_store_01.db` → 批次页看到 21 单迁入、1 张换号；
2. 客服查单：门店 `ST01` + 原单号 `SO-1001` → 中心单号 `SO-1001-ST01`，明细 3 行；
3. 上传 `samples/branch_bad_orphan.db`（门店 `ST03`）→ 批次失败，提示孤儿明细，查单为空；
4. 再次上传 `branch_store_01.db` → 直接回到首次批次 `#1`，提示“首次记录·重复上传”；
5. 在“中心开单”提交订单，任务页实时跳动等待秒数，完成后显示实际等待（排队+处理）。

停止：`docker compose down`（数据保留在 `./data`；如需重置删除 `./data` 后重新启动）。

## 方式二：本地运行

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
# 可选：生成样例（仓库已附带 samples/*.db，跳过亦可）
python scripts/make_samples.py
# 带演示种子启动（与 Compose 等价）
SEED_DEMO=1 python run.py
# 打开 http://127.0.0.1:5000
```

生产式本地启动（与容器同一入口）：

```bash
CENTRAL_DB=./data/central.db UPLOAD_DIR=./data/uploads SEED_DEMO=1 \
  gunicorn -w 1 -k gthread --threads 8 -b 0.0.0.0:8000 wsgi:app
```

### 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `CENTRAL_DB` | `data/central.db` | 中心 SQLite 库路径 |
| `UPLOAD_DIR` | `data/uploads` | 上传分库保存目录 |
| `MAX_UPLOAD_MB` | `64` | 上传大小上限 |
| `SEED_DEMO` | `0` | 启动时若中心库为空则写入 SO-1001/SO-1002 演示单 |
| `RUN_QUEUE_WORKER` | `1` | 是否启动后台队列线程（测试可关，手动 `queue.drain()`） |
| `ORDER_NO_PREFIX` | `C` | 自动中心单号前缀（`C + yyyymmdd + 6 位序列`） |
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
| `GET /` | 合库上传页 + 最近批次 + 队列计数 |
| `POST /merge/upload` | multipart 上传（`store_code`、`store_name`、`branch_file`），302 到批次页 |
| `GET /batches/<id>` | 批次状态、统计、单号对照分页/搜索 |
| `GET /batches/<id>/status` | 批次状态 JSON（前端轮询） |
| `GET /lookup?store_code=&original_no=` | 客服查单页（含明细） |
| `GET /api/lookup?store_code=&original_no=` | 查单 JSON，未命中 404 |
| `GET /orders` / `GET /orders/new` / `POST /orders` | 中心订单列表 / 开单表单 / 提交入队 |
| `GET /orders/<id>` | 订单详情（含对照信息与明细） |
| `GET /jobs/<uuid>` / `GET /jobs/<uuid>/status` | 排队任务页 / 状态与等待时长 JSON |
| `GET /api/queue` / `GET /api/health` | 队列计数 / 健康检查（含 worker 存活） |

## 并发与一致性设计要点

- 中心库启用 **WAL + `busy_timeout=60s`**；所有重写入都经单 worker 串行执行，
  合库是一个 `BEGIN IMMEDIATE` 大事务，开单也是独立短事务。
- 上传请求线程只做保存、哈希、批次/任务行写入（短事务）；合库期间并发开单的任务行可正常提交，
  任务在 FIFO 队列中等待，`queue_wait_ms`（开始−提交）与 `total_wait_ms`（完成−提交）如实记录。
- 任务状态持久化在 `jobs` 表；进程重启时残留 `running` 重置为 `queued` 并恢复队列
  （合库/开单均事务化，重跑安全）；任务领取带 `status='queued'` 条件原子更新。
- 重号判定集合在合库事务开始时快照中心全部 `order_no`，事务内把本批已分配号也加入集合，
  保证批内不撞号；换号生成器对 `原号-门店` 再撞号追加 `-2/-3`。

## 自测

```bash
pip install -r requirements-dev.txt

# 1) 单元/集成测试（15 项：换号规则、孤儿回滚、重传幂等、并发入队、表单流程等）
python -m pytest tests/

# 2) 端到端自测：自动用 gunicorn 拉起真实服务，27 项断言
#    （并发 12 单 + 3 万单合库重叠、失败回滚计数、重传幂等、完整性）
python scripts/selftest.py

# 3) 随仓库样例 + SEED_DEMO 演示路径冒烟
python scripts/smoke_demo.py
```

实测结果与未完成项见 [`DELIVERY.md`](DELIVERY.md)。
