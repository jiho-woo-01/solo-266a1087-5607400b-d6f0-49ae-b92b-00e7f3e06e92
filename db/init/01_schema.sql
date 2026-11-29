-- 01_schema.sql：工单与检验记录表（演练库结构，同结构空表可直接导入）
CREATE TABLE IF NOT EXISTS work_orders (
    id           BIGINT PRIMARY KEY,
    batch_no     VARCHAR(40) NOT NULL,
    product_code VARCHAR(40) NOT NULL,
    quantity     INTEGER NOT NULL,
    status       VARCHAR(20) NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_work_orders_batch_no ON work_orders (batch_no);

CREATE TABLE IF NOT EXISTS inspection_records (
    id            BIGINT PRIMARY KEY,
    work_order_id BIGINT NOT NULL
        REFERENCES work_orders (id),
    batch_no      VARCHAR(40) NOT NULL,
    inspector     VARCHAR(40) NOT NULL,
    result        VARCHAR(20) NOT NULL,
    defect_note   TEXT,
    inspected_at  TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_inspection_records_batch_no
    ON inspection_records (batch_no);
CREATE INDEX IF NOT EXISTS idx_inspection_records_work_order_id
    ON inspection_records (work_order_id);
