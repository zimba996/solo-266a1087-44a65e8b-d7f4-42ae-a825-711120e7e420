# 交付说明：门店订单合库台 —— 慢校验解耦与登记顺序入库改造

> 本轮任务（对应工作区基线提交 `a4ab26a` 的上一版交付）：
> 大分库校验耗时长，中心开单跟着排队。要求：
> 1. 中心单能在分库校验完成前入库；
> 2. 各分库仍按合库任务的**登记顺序**入库，即使后交的先通过校验；
> 3. 前一批失败后继续处理下一批；
> 4. 单号以实际入库先后为准——中心单先用掉原单号，随后迁入的旧单按原规则换号；
> 5. 用原数据卷重启后，继续处理还在排队/合库中断的批次，已入库批次保留原单号对照和统计；
> 6. 用 Docker Compose 启动，从原网页演示慢校验时开单；
> 7. 交付前核对实际改动，自测同号、校验失败和重启，说明实现内容、实测结果和未完成项。

## 一、实现内容

### 1. 核心架构：合库拆成“并发校验 + 顺序入库”两阶段（新增 `app/pipeline.py`）

旧实现中，分库校验 `inspect_branch`（大库读取/孤儿检查，最慢的部分）与中心开单共用
**同一条单 worker FIFO 队列**，校验期间开单必然排队。新实现把合库改为显式状态机：

```
merge_batches.status:
  queued ──► validating ──► validated ──► merging ──► succeeded
              │              │               │
              └─ 校验失败 ───┴───────────────┴─ 入库异常 → failed（终态）
```

- **校验阶段（可并发、可乱序）**：`MergePipeline` 内置 `ThreadPoolExecutor`
  （线程数 `MERGE_VALIDATE_WORKERS`，默认 2）。每个批次独立执行只读
  `services.inspect_branch`（只打开分库文件，不持中心库写锁），失败立即把该批置
  `failed` 并写入 `error_kind/message`（`schema/data/orphan_detail/...`）。
  后登记的批次完全可能先到 `validated`——这正是需求 2 的前提。
- **入库阶段（严格登记顺序）**：唯一的 `merge-coordinator` 守护线程每轮取
  `SELECT * FROM merge_batches WHERE status NOT IN ('succeeded','failed') ORDER BY id LIMIT 1`。
  `id` 即上传登记顺序（自增主键）。只有当这个**最早的未终态批次**已是 `validated`
  时才调用 `_commit_batch`：原子占位 `validated→merging` 后开启单个
  `BEGIN IMMEDIATE`，复用既有 `_apply_merge_transaction` 完成
  订单→明细→单号对照→批次统计/成功状态的同事务提交。
  因此：
  - 入库顺序恒等于登记顺序，与校验完成先后无关（后批先过校验只会在 `validated` 等待，
    并记录 `merge_wait_ms`）；
  - 某批校验失败或入库回滚只影响它自己（终态 `failed`），协调器下一轮直接处理
    更早队列之后的下一批，**永不因单批失败而停止**；
  - 单号重号判定仍在合库事务内快照中心全部 `order_no`，以事务提交时刻的实际入库
    集合为准；中心开单走独立通道，先提交即保有原号。
- **中心开单通道保持独立**：`app/queue.py` 的 `JobQueue` 现在只注册 `create_order`
  处理器（`app/__init__.py`），仍是持久化 `jobs` 表 + 单 worker FIFO + 毫秒等待
  计时 + 重启恢复。开单短事务与校验阶段互不阻塞；仅在合库大事务持写锁的瞬间由
  SQLite WAL + `busy_timeout=60s` 串行化（实测大合库事务约 1.2–2.2s，开单事务
  毫秒级，且慢校验的 5–8 秒窗口内根本没有合库写事务）。

### 2. 慢校验演示钩子（真实时序，非模拟结果）

- `merge_batches` 新增 `validate_delay_ms` 列；上传表单新增勾选框
  “🐢 演示慢校验：本批校验阶段额外等待约 N 秒”（`app/templates/index.html`），
  勾选后路由把 `settings.demo_slow_seconds`（环境变量 `SLOW_VALIDATE_SECONDS`，
  默认 8）写入该批；校验 worker 在 `inspect_branch` 前 `sleep` 该时长并计入
  `validation_ms`。不勾选时延迟为 0，大库按真实速度校验。
- 该钩子只用于在随仓库的小样例上稳定复现“大分库校验久”的时间窗口；
  校验规则、事务、换号、回滚全部是真实代码路径。自测脚本用
  `SLOW_VALIDATE_SECONDS=5`、网页演示用 Compose 的 8 秒。
- 批次页新增四步阶段时间线（①登记 ②只读校验 ③按登记顺序等待 ④事务入库）与
  各阶段耗时；首页新增“两阶段流水线状态”计数条与开单通道计数；
  `/api/health`、`/api/queue` 新增 `pipeline_alive` 与 `pipeline` 各阶段计数
  （保留 `worker_alive` 兼容旧脚本）。

### 3. 持久化与重启恢复（需求 5）

- `app/schema.sql` 为 `merge_batches` 增加 12 个阶段计时/延迟列与
  `idx_batches_status_id(status,id)` 索引；`app/db.py::init_db` 增加幂等
  `_migrate`（`PRAGMA table_info` 比对后 `ALTER TABLE ADD COLUMN`），
  **旧数据卷可直接升级**。
- `MergePipeline.start()` 先 `recover_interrupted()`：把残留的
  `validating/validated/merging` 以及上一版的 `processing` 统一重置为 `queued`
  并按 id 重新提交校验；`queued` 本就是待处理。成功/失败是终态，绝不重跑。
- 安全性：合库的订单/明细/对照与批次 `succeeded` 状态在**同一事务**提交，
  进程被 `SIGKILL` 时 SQLite/WAL 回滚未提交事务，所以 `merging` 残留批次
  重跑不会产生半截或重复数据；上传原件保存在持久化 `UPLOAD_DIR`，重新校验直接
  读原文件，不依赖进程内存中的解析结果。
- 开单 `jobs` 表的残留 `running` 仍由 `JobQueue` 恢复为 `queued` 重跑
  （开单本身事务化）。旧版数据卷里若有历史 `merge` 类型 job，新工厂不再注册
  该处理器，会被标记为“未知任务类型”失败留痕；对应批次由新流水线接管，
  不存在双执行器。

### 4. 网页与部署

- 模板/JS：`index.html`（慢校验勾选、双车道计数、新状态徽标）、
  `batch.html`（六态文案 + 阶段时间线 + 耗时行 + 失败续批提示）、
  `order_new.html`（独立快速通道说明）、`static/app.js`（批次轮询按新阶段
  更新徽标/进度/时间线；任务页计时不变）、`style.css`（新徽标与演示行样式）。
- `docker-compose.yml`：新增 `MERGE_VALIDATE_WORKERS=2`、
  `SLOW_VALIDATE_SECONDS=8` 环境变量与卷/恢复注释；其余（端口 8000、
  `./data:/app/data`、`SEED_DEMO=1`、健康检查、`restart: unless-stopped`）不变。
- `Dockerfile`：CMD 仍是 `gunicorn -w 1 -k gthread --threads 8 -b 0.0.0.0:8000`
  （timeout 提到 300 以容纳超大合库），注释更新为三条后台执行线。
- 新增三个脚本：
  - `scripts/selftest.py` 重写为新语义 E2E（自动拉起同款 gunicorn，40 项断言）；
  - `scripts/restart_check.py` 新增：真实 `SIGKILL` 进程组 + 同一数据卷三次启停，
    覆盖校验中断与 6 万单合库途中中断；
  - `scripts/web_demo.py` 新增：对已运行的 Compose 服务用与网页完全相同的表单/接口
    走完整慢校验演示（16 项断言）。
- 测试新增 `tests/test_pipeline.py`（4 个用例），`tests/conftest.py` 的
  `run_queue` 现在同时驱动开单队列与流水线 `drain()`。
- 文档：`README.md`、`samples/README.md` 全部按新架构与新演示路径重写。

## 二、交付前改动核对（实际执行）

- 改动文件（相对基线提交 `a4ab26a` 导出的 `/tmp/baseline-head` 逐文件 diff）：
  - 修改 17 个：`Dockerfile`、`docker-compose.yml`、`README.md`、`samples/README.md`、
    `app/__init__.py`、`app/config.py`、`app/db.py`、`app/routes.py`、
    `app/schema.sql`、`app/services.py`、`app/static/app.js`、`app/static/style.css`、
    `app/templates/index.html`、`app/templates/batch.html`、`app/templates/order_new.html`、
    `scripts/selftest.py`、`tests/conftest.py`；
  - 新增 4 个：`app/pipeline.py`（417 行）、`tests/test_pipeline.py`（366 行）、
    `scripts/restart_check.py`（442 行）、`scripts/web_demo.py`（218 行）；
  - 未改动：`app/queue.py`、`app/seed.py`、`app/samplegen.py`、其余模板、
    `scripts/smoke_demo.py`、`scripts/make_samples.py`、`tests/test_merge.py`、
    `tests/test_queue_http.py` 等。
- `python -m compileall app scripts tests run.py wsgi.py` 通过；
- `ruff check app scripts tests run.py wsgi.py`（ruff 0.17.6）→ **All checks passed**
  （自动修复了导入排序、未用 noqa 等 12 处，剩余 4 处人工处理：冗余 `int()`、
  未用变量、未用解包、清理句柄的 try-pass）；
- `node --check app/static/app.js`：**首次检查发现我在批次轮询里误用了 Python 切片
  `timestamp[11:]`（JS 应为 `.slice(11)`），该语法错误会让整个 app.js 解析失败、
  页面轮询与明细编辑器全部失效**；已改为 3 处 `.slice(11)` 并复检通过；
  随后用测试客户端渲染了 `queued/validated/succeeded/failed` 四种批次页与首页，
  确认所有新 DOM 钩子（`batch-panel/batch-steps/data-phase-*` 等）与模板一致；
- `docker-compose.yml` 通过 PyYAML 解析（服务 `web`、`8000:8000`、
  `./data:/app/data`、8 个环境变量、健康检查齐全）；
- 工作区 git 索引在本归档环境中为空（基线文件在索引中表现为 staged-delete、
  工作区文件为 untracked 状态），本次未执行任何 git commit（按约定仅在用户要求时提交）；
  改动核对使用 `git archive HEAD` 导出基线后 `diff -rq` 完成。

## 三、实测结果（本环境真实执行）

环境：Debian 12 容器，Python 3.11.2 / SQLite 3.40.1；独立虚拟环境
`/tmp/venv`（pip bootstrap）安装 Flask 3.1.3、Werkzeug 3.1.9、gunicorn 27.0.1、
pytest 9.2.0、requests 2.34.2、PyYAML 6.0.4、ruff 0.17.6。
**本沙箱没有 docker 二进制、没有 `/var/run/docker.sock`、无 sudo/root，
因此无法字面执行 `docker compose up`**；改为用与 Dockerfile CMD 完全相同的
gunicorn 参数（`-w 1 -k gthread --threads 8 -b 0.0.0.0:8000 --timeout 300 wsgi:app`）
和与 compose 一致的环境变量、`./data` 绑定卷布局启动真实进程做等价实测，
并单独验证了 compose YAML。所有脚本均以该 venv 的 Python 运行。

### 1. 单元/集成测试：`python -m pytest tests/` → **19 passed**（约 4.3s）

- 原 15 个用例（换号规则、中心在先不被覆盖、孤儿回滚、重传幂等、额外表/非 SQLite
  拒绝、开单流程、自动单号、显式重号失败、24 线程并发入队、健康/队列 API、404）
  在新流水线装配下**全部保持通过**（`conftest.run_queue` 改为同时驱动两通道）；
- 新增 `tests/test_pipeline.py` 4 个用例全部通过：
  1. **乱序校验/顺序入库/同号**：中心先开 `SHARED`；#1（ST-ORD1，注入 1200ms
     校验延迟）含 `SHARED/ORD1-ONLY`，#2（ST-ORD2，无延迟）含 `SHARED/ORD2-ONLY`；
     测试真实观察到 `#2=validated 且 #1=validating`；终态断言
     `#1.finished_ms < #2.finished_ms`、`#2.merge_wait_ms>=500`、
     `#1.validation_ms>=1100`；对照为 `SHARED→SHARED-ST-ORD1`、
     `SHARED→SHARED-ST-ORD2`（均 renumbered=1），中心 `SHARED` 仍为 central，
     `ORD1-ONLY/ORD2-ONLY` 保留原号，全库无重复单号；
  2. **失败续批**：ST-BAD 孤儿批 failed(orphan_detail) 后，ST-NEXT（2 单）与
     ST-NEXT2（1 单）均 succeeded 且查单 200；
  3. **重启恢复（进程内重建流水线 + 同一 db 文件）**：先成功的 ST-KEEP 对照/统计
     快照；再人为把两个批次置为 `merging`/`validating`，用新 `MergePipeline`
     `recover_interrupted()+drain()` 后两批成功（1 单/2 单），ST-KEEP 的
     `order_id/central_order_no/全部统计` 与重启前完全一致，无重复数据，
     `integrity_check=ok`；第三次重建恢复为空操作；
  4. **慢校验不挡网页开单（全链路线程）**：以 `slow=1`（1s）上传 ST-SLOW 后启动
     真实开单 worker 与流水线，网页表单提交显式单号 `WEB-FAST-1`，任务
     `succeeded` 且 `total_wait_ms<1500`（实测远小于 1s 窗口），开单完成时批次
     仍处于非终态；最终慢批成功、`SLOW-1` 保留原号。

### 2. 端到端自测：`python scripts/selftest.py` → **40/40 checks PASSED，退出码 0**

自动拉起 gunicorn（工作目录 `/tmp/merge-selftest-cvlae5hp`，端口 46449，
`SLOW_VALIDATE_SECONDS=5`、`MERGE_VALIDATE_WORKERS=2`）。关键实测输出：

- 健康接口 `worker_alive=true, pipeline_alive=true`；首页含慢校验勾选框、
  开单页含独立通道说明；
- 前置中心单 `SHARED-NO` 网页开单成功（wait=18ms，原号保留）；
- 批次 #1（ST-REG1，慢校验 5s，含 `SHARED-NO/REG1-ONLY`）与 #2（ST-REG2，
  快，含 `SHARED-NO/REG2-ONLY`）登记后，**实测抓到 `b1=validating b2=validated`
  的乱序窗口**；
- 慢窗口内 12 线程并发提交 12 个网页开单：**12/12 成功，提交墙钟 0.33s，
  `total_wait_ms = [4,34,35,49,52,57,57,58,58,58,59,60]`（毫秒）**；
  每个单完成时批次 #1 状态均为 `validating`——对比旧架构同场景开单排队约
  1.9–2.05s（上一版 DELIVERY 记录），解耦目标达成；
- 顺序入库证据：`B1 validation_ms=5005`；`finished_ms B1=...257 < B2=...265`；
  `B2 merge_wait_ms=5013`（完整等完 #1 的慢校验与入库）；两批均成功，
  换号各 1 张；查单 `ST-REG1/SHARED-NO→SHARED-NO-ST-REG1`、
  `ST-REG2/SHARED-NO→SHARED-NO-ST-REG2`，`REG1-ONLY` 保留；订单列表同时可见
  三个 `SHARED-NO*` 单号，中心行 source=central，全库 dup=0；
- 失败续批：`branch_bad_orphan.db`（ST03）→ `failed/orphan_detail`，
  消息含“找不到原单…全部不生效”；随后 ST-AFTER 好批（3 单）→ succeeded，
  `AFTER-2` 查单 200；计数段核对：失败批 0 写入、后续批精确 +3 订单/+3 对照；
  ST03 查单 404；
- 压测：30000 单/60000 明细分库 8852KB（生成 0.60s），合库
  `inserted=30000/60000`、**`merge_ms=1192`**，段内订单增量精确 30000；
- 重传幂等：ST-R 首次 #6 成功（R-1→R-1），同文件再传 302 `/batches/6?reused=1`；
  慢样例 ST-REG1 文件（即使带 slow=1 表单）重传命中 `/batches/1?reused=1`；
  库内 ST-R 批次=1/对照=3/订单=3 且对照号不变；
- 页面 `/`、`/lookup`、`/orders/new`、`/orders`、`/batches/1`、`/batches/3`
  均 200，`/jobs/nonexistent` 404；`PRAGMA integrity_check=ok`，
  孤儿明细/悬空对照/重复单号均为 0。

### 3. 重启恢复实测：`python scripts/restart_check.py` → **24/24 checks PASSED，退出码 0**

数据卷 `/tmp/restart-check-sf1zqd4z`（`data/central.db` + `uploads/`），
三次启动使用**同一卷**，杀进程用 `killpg(SIGKILL)` 整个进程组（模拟容器崩溃）：

- **阶段 1（校验中被杀）**：#1 ST-RST1 慢批（6s 延迟，含 `RST-CENTRAL-1`）、
  #2 ST-RST2 快批；kill 前中心单 `RST-CENTRAL-1` 网页开单成功（wait=5ms）；
  抓到 `B1=validating B2=validated` 后 SIGKILL；崩溃现场直查库：
  `B1=validating、B2=validated、中心单已落盘=1`；
- **阶段 2（同卷重启）**：健康正常、`pipeline_alive=true`；恢复后 B1 重新校验并
  成功（2 单、换号 1），B2 按序随后成功，
  `b1_fin=...6326 < b2_fin=...6336`、`B2 merge_wait=6018ms`；
  kill 前的中心原单号保留，重启后迁入的重号旧单换号为
  `RST-CENTRAL-1-ST-RST1`（跨重启的“中心先用原号、旧单后换号”成立）；
  `RST2-A` 保留原号；
- **阶段 3（合库事务中被杀）**：生成 60000 单/120000 明细分库（17408KB，
  生成 1.0s）登记为 #3；10ms 轮询真实抓到 `status=merging` 瞬间 SIGKILL；
  杀后直查：批次停在 `merging`、`orders WHERE store_code='ST-BIG'` = **0**
  （大事务原子回滚，无半截数据）；
- **阶段 4（第三次启动）**：#3 重新合库成功
  `60000 单 / 120000 明细 / 60000 对照`，**`merge_ms=2198`**；
  B1/B2 的完整批次统计行与单号对照映射快照在再次重启后**逐字段相同**
  （含 `RST-CENTRAL-1|...→RST-CENTRAL-1-ST-RST1`）；中心单仍唯一=1；
  最终 `integrity_check=ok`、dup/orphan/map_orphan 全 0、ST-BIG 计数精确；
  重启后 `/`、`/batches/1|2|3`、查单页均 200。

### 4. Docker Compose 等价网页演示（端口 8000 + `./data` 卷）

因无 Docker 守护进程，按 `docker-compose.yml` 的环境与卷布局，用 Dockerfile
同款 gunicorn 命令在 `0.0.0.0:8000` 启动（`CENTRAL_DB=/workspace/data/central.db`、
`UPLOAD_DIR=/workspace/data/uploads`、`SEED_DEMO=1`、`MERGE_VALIDATE_WORKERS=2`、
`SLOW_VALIDATE_SECONDS=8`），随后运行 `python scripts/web_demo.py`：
**16/16 项 PASS，`WEB DEMO PASSED`**（日志 `/tmp/web-demo-run.log`）：

- 10:07:24 勾选慢校验上传 `samples/branch_store_01.db`（ST01）→ 批次 #1；
  同秒用网页同一表单提交中心单 `WEB-DEMO-100724` → **实际等待 2ms
  （排队 1 + 处理 1）**，完成时批次状态 `validating`；
- 随后上传 `branch_store_02.db`（ST02，不勾慢）→ 实测
  `ST01=validating ST02=validated` 乱序窗口；
- 10:07:32（8 秒窗口后）#1 成功：21 单/换号 1，`validation_ms=8005`、
  `merge_ms=4`；#2 紧随入库，`b1_fin < b2_fin`、`merge_wait_ms=8001`；
  查单 `ST01/SO-1001→SO-1001-ST01`、`ST02/SO-1002→SO-1002-ST02`；
  网页中心单在订单列表可查；
- `branch_bad_orphan.db`（ST03）→ failed/orphan_detail、查单 404；
  临时生成的 ST-AFTER 好批 → 成功且 `AFTER-DEMO-1` 可查（失败续批）。
- **同卷重启核对**：SIGTERM 停服后用同一 `/workspace/data` 再次启动，
  健康双通道存活；直查/接口核对批次 #1–#4 状态统计不变
  （21/16/失败/1，对照 21/16/0/1），三条关键查单全部正确，
  `WEB-DEMO-100724` 仍在订单列表；库计数
  `orders=41（2 种子+1 网页单+21+16+1）、items=80、mappings=38、batches=4、jobs=1`，
  `integrity_check=ok`。验证完毕已停服并删除工作区运行时 `data/`
  （`.gitignore` 本就忽略），保证用户首次 `docker compose up` 是干净种子卷。

### 5. 样例冒烟回归：`python scripts/smoke_demo.py` → **DEMO SMOKE PASSED**

最终代码上重跑：SEED_DEMO=1 全新临时库；ST01 21 单/换号 1、
`ST01/SO-1001→SO-1001-ST01`；ST02 16 单/换号 1；ST03 孤儿失败 404；
重传 store_01 回批次 #1；主要页面 200、`/jobs/nonexistent` 404；
种子库网页开单成功 `C20261205000001`（wait=19ms）。

## 四、未完成项与已知限制

1. **未在真实 Docker 守护进程中执行 `docker compose up`**：本沙箱无 docker/Podman
   二进制、无 socket、无 root/sudo 且无法安装；compose 文件已做 YAML 解析与逐项
   核对，容器入口与全部 E2E/演示均用 Dockerfile 中完全相同的 gunicorn 命令、
   相同环境变量和 `./data` 卷布局在宿主机真实进程上验证（含一次同卷重启）。
   在有 Docker 的机器上 `docker compose up --build` 即可按 `samples/README.md`
   走浏览器演示；首次构建需拉 `python:3.12-slim` 与 PyPI 依赖。
2. **未做真实浏览器视觉/交互回归**：环境无浏览器；已用 `node --check` 校验 JS
   语法（并据此修复了一个会导致整份 app.js 失效的切片语法错误）、交叉核对全部
   DOM 钩子、用测试客户端渲染四种批次态页面，并用 HTTP 完整驱动所有表单/轮询
   接口。建议人工按 `samples/README.md` 在浏览器点一遍慢校验演示与批次时间线。
3. **单进程队列/流水线假设不变**：Compose 固定 `gunicorn -w 1`（多线程）；
   状态持久化与原子领取保证单进程内语义和重启恢复，但不支持多副本分布式执行；
   水平扩展需外置 broker 或独立 worker 抢占。
4. **无认证/授权/CSRF/审计**：定位内网客服工具；公网暴露需前置网关鉴权或补
   Flask-Login/CSRF。
5. **慢校验延迟是显式演示开关**：仅网页勾选（或测试脚本）注入，按批次持久化
   `validate_delay_ms`；不勾选时走真实校验耗时。它不模拟任何业务结果，
   所有校验与合库规则均为真实执行。
6. **超大分库仍整文件读入内存校验**（与上一版相同）：6 万单/12 万明细约 17MB
   实测无压力；百万级建议改流式（孤儿单号集合仍需先收集）。
7. **重叠快照的明细级合并未做**：同门店同一原单已被更早不同文件批次迁入时，
   按“入库在先”跳过整单（`skipped_existing`），不合并新明细；同文件重传由
   哈希幂等覆盖。
8. **Git 提交未执行**：本归档工作区的 git 索引为空（环境归档方式所致），
   所有交付改动都在工作区，未 commit；需要时可在 `main` 上整理一次提交
   （提交信息按要求带 `Co-Authored-By: Claude Code <noreply@anthropic.com>`）。

## 五、复现命令

```bash
# 安装依赖（Python 3.11+；本报告使用 /tmp/venv）
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

# 1) 19 项 pytest（含本轮流水线 4 项）
python -m pytest tests/

# 2) 40 项真实 gunicorn E2E（慢窗口并发开单/乱序顺序/同号/失败续批/压测/幂等）
python scripts/selftest.py

# 3) 24 项 kill -9 + 同卷重启恢复（校验中断 + 6 万单合库中断）
python scripts/restart_check.py

# 4) Docker Compose 网页演示（有 Docker 的机器）
docker compose up --build
python scripts/web_demo.py --base-url http://127.0.0.1:8000
# 浏览器手动路径见 samples/README.md

# 5) 样例冒烟
python scripts/smoke_demo.py

# 6) 静态检查
python -m compileall app scripts tests run.py wsgi.py
ruff check app scripts tests run.py wsgi.py
node --check app/static/app.js
```

## 六、一句话结论

本轮把“慢校验”从开单与合库的串行关键路径上移除：校验在并发阶段乱序完成，
入库协调器严格按批次登记顺序提交，失败不续阻后续批次；中心单独立快速通道在
校验窗口内毫秒入库并先用原号，旧单在其后按既有规则换号；全部状态持久化，
两次 SIGKILL 重启与同卷数据核对证明排队/中断批次可续跑、已入库对照与统计
原样保留。19 个 pytest、40 项 E2E、24 项重启断言、16 项网页演示与样例冒烟
在本环境全部真实通过；唯一未执行的是沙箱内不存在的 Docker 守护进程，
已用完全相同的容器入口与卷布局等价验证并如实标注。
