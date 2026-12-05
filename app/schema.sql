-- 中心库 schema：中心订单、迁入订单、单号对照、合库批次、任务队列、计数器。
-- 合库的原子性由 services.merge_branch 在单个 BEGIN IMMEDIATE 事务内保证。

CREATE TABLE IF NOT EXISTS stores (
    store_code  TEXT PRIMARY KEY,
    store_name  TEXT NOT NULL DEFAULT '',
    created_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS merge_batches (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,  -- 登记顺序：合库入库严格按此 id 升序
    batch_uuid      TEXT NOT NULL UNIQUE,
    store_code      TEXT NOT NULL,
    store_name      TEXT NOT NULL DEFAULT '',
    filename        TEXT NOT NULL,
    file_path       TEXT NOT NULL,
    file_sha256     TEXT NOT NULL,
    file_size       INTEGER NOT NULL DEFAULT 0,
    -- 两阶段流水线状态：
    --   queued     已登记，等待只读校验
    --   validating 校验中（结构/重复单号/孤儿明细，可能很慢；不持中心库写锁）
    --   validated  校验通过，等待“登记顺序”轮到本批入库
    --   merging    按顺序执行单事务入库（订单/明细/对照/统计一起提交）
    --   succeeded  已入库（对照与统计永久保留）
    --   failed     校验或入库失败（终态；协调器继续处理后续批次）
    -- 旧版状态 processing 在重启恢复时统一重置为 queued 重跑（合库事务原子，重跑安全）
    status          TEXT NOT NULL DEFAULT 'queued',
    error_kind      TEXT NOT NULL DEFAULT '',         -- schema|orphan_detail|data|validation|order_no_conflict|...
    message         TEXT NOT NULL DEFAULT '',
    total_orders    INTEGER NOT NULL DEFAULT 0,
    total_items     INTEGER NOT NULL DEFAULT 0,
    inserted_orders INTEGER NOT NULL DEFAULT 0,
    inserted_items  INTEGER NOT NULL DEFAULT 0,
    renumbered      INTEGER NOT NULL DEFAULT 0,
    skipped_existing INTEGER NOT NULL DEFAULT 0,
    mappings_count  INTEGER NOT NULL DEFAULT 0,
    job_id          INTEGER,
    -- 计时与慢校验演示
    registered_ms       INTEGER NOT NULL DEFAULT 0,  -- 登记时刻（提交上传）
    validate_delay_ms   INTEGER NOT NULL DEFAULT 0,  -- 本批校验阶段人为/演示延迟（毫秒）
    validate_started_at TEXT,
    validate_started_ms INTEGER NOT NULL DEFAULT 0,
    validated_at        TEXT,
    validated_ms        INTEGER NOT NULL DEFAULT 0,  -- 校验通过时刻
    validation_ms       INTEGER NOT NULL DEFAULT 0,  -- 校验阶段耗时（含演示延迟）
    merge_started_at    TEXT,
    merge_started_ms    INTEGER NOT NULL DEFAULT 0,
    merge_wait_ms       INTEGER NOT NULL DEFAULT 0,  -- 校验通过 → 轮到入库 的顺序等待
    finished_at         TEXT,
    finished_ms         INTEGER NOT NULL DEFAULT 0,
    merge_ms            INTEGER NOT NULL DEFAULT 0,  -- 入库事务耗时
    created_at      TEXT NOT NULL,
    started_at      TEXT,                            -- 兼容旧字段：首次进入处理的时间
    -- 同一门店 + 同一文件内容只允许一个批次：重传命中首次记录
    UNIQUE (store_code, file_sha256)
);

-- 协调器按登记顺序挑选最早的未终态批次
CREATE INDEX IF NOT EXISTS idx_batches_status_id ON merge_batches(status, id);

CREATE TABLE IF NOT EXISTS orders (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    order_no            TEXT NOT NULL UNIQUE,  -- 中心最终单号（重号旧单在此被换号）
    store_code          TEXT,                  -- 迁入单归属门店；中心开单为 NULL
    store_name          TEXT NOT NULL DEFAULT '',
    original_order_no   TEXT,                  -- 门店原单号
    source              TEXT NOT NULL DEFAULT 'central', -- central|merged
    status              TEXT NOT NULL DEFAULT '已确认',
    customer_name       TEXT NOT NULL DEFAULT '',
    contact             TEXT NOT NULL DEFAULT '',
    remark              TEXT NOT NULL DEFAULT '',
    total_amount        REAL NOT NULL DEFAULT 0,
    item_count          INTEGER NOT NULL DEFAULT 0,
    occurred_at         TEXT NOT NULL DEFAULT '',  -- 分库中的原下单时间（如有）
    batch_id            INTEGER REFERENCES merge_batches(id),
    created_at          TEXT NOT NULL             -- 入库时间：重号先后判定的实际依据
);

CREATE TABLE IF NOT EXISTS order_items (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id      INTEGER NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    line_no       INTEGER NOT NULL DEFAULT 0,
    sku           TEXT NOT NULL DEFAULT '',
    product_name  TEXT NOT NULL DEFAULT '',
    quantity      REAL NOT NULL DEFAULT 0,
    unit_price    REAL NOT NULL DEFAULT 0,
    amount        REAL NOT NULL DEFAULT 0,
    created_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS number_mappings (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id          INTEGER NOT NULL REFERENCES merge_batches(id),
    store_code        TEXT NOT NULL,
    store_name        TEXT NOT NULL DEFAULT '',
    original_order_no TEXT NOT NULL,
    central_order_no  TEXT NOT NULL,
    order_id          INTEGER NOT NULL REFERENCES orders(id),
    renumbered        INTEGER NOT NULL DEFAULT 0,
    created_at        TEXT NOT NULL,
    -- 客服按“门店 + 原单号”查历史；同一门店同一原单只有首次入库的对照生效
    UNIQUE (store_code, original_order_no)
);

CREATE INDEX IF NOT EXISTS idx_items_order ON order_items(order_id);
CREATE INDEX IF NOT EXISTS idx_orders_source ON orders(source);
CREATE INDEX IF NOT EXISTS idx_orders_store_orig ON orders(store_code, original_order_no);
CREATE INDEX IF NOT EXISTS idx_map_lookup ON number_mappings(store_code, original_order_no);
CREATE INDEX IF NOT EXISTS idx_map_central ON number_mappings(central_order_no);
CREATE INDEX IF NOT EXISTS idx_batches_store ON merge_batches(store_code, created_at);

CREATE TABLE IF NOT EXISTS jobs (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    job_uuid        TEXT NOT NULL UNIQUE,
    kind            TEXT NOT NULL,               -- create_order|merge
    status          TEXT NOT NULL DEFAULT 'queued', -- queued|running|succeeded|failed
    payload         TEXT NOT NULL DEFAULT '{}',
    result          TEXT NOT NULL DEFAULT '{}',
    error           TEXT NOT NULL DEFAULT '',
    enqueued_at     TEXT NOT NULL,
    started_at      TEXT,
    finished_at     TEXT,
    enqueued_ms     INTEGER NOT NULL DEFAULT 0,
    started_ms      INTEGER NOT NULL DEFAULT 0,
    finished_ms     INTEGER NOT NULL DEFAULT 0,
    queue_wait_ms   INTEGER NOT NULL DEFAULT 0,  -- 排队等待：开始处理 - 提交
    process_ms      INTEGER NOT NULL DEFAULT 0,  -- 实际处理耗时
    total_wait_ms   INTEGER NOT NULL DEFAULT 0  -- 页面展示的实际等待时长：完成 - 提交
);

CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status, id);

CREATE TABLE IF NOT EXISTS counters (
    name   TEXT PRIMARY KEY,
    value  INTEGER NOT NULL DEFAULT 0
);
