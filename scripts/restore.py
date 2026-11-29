#!/usr/bin/env python3
"""将备份 ZIP 按顺序导入同结构空表。

用法（在 api 容器内，或任何能连到目标库且装有 psycopg 的环境）：

    python scripts/restore.py backup_B2026-1101_xxx.zip \
        --dsn postgresql://backup:backup@db:5432/plant \
        --target-schema restore_b2026_1101

说明：
  - 自动在目标 schema 下创建与演练库同结构的空表；
  - 按 ZIP 内 01 -> 02 的顺序 COPY，先父表后子表，外键可直接生效；
  - 默认目标表必须为空，加 --truncate 可先清空。
"""
from __future__ import annotations

import argparse
import zipfile

import psycopg

SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS {schema}.work_orders (
    id BIGINT PRIMARY KEY,
    batch_no VARCHAR(40) NOT NULL,
    product_code VARCHAR(40) NOT NULL,
    quantity INTEGER NOT NULL,
    status VARCHAR(20) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS {schema}.inspection_records (
    id BIGINT PRIMARY KEY,
    work_order_id BIGINT NOT NULL REFERENCES {schema}.work_orders(id),
    batch_no VARCHAR(40) NOT NULL,
    inspector VARCHAR(40) NOT NULL,
    result VARCHAR(20) NOT NULL,
    defect_note TEXT,
    inspected_at TIMESTAMPTZ NOT NULL
);
"""

# 导入顺序固定：父表在前、子表在后
IMPORT_ORDER = ["01_work_orders.csv", "02_inspection_records.csv"]


def main() -> None:
    parser = argparse.ArgumentParser(description="备份 ZIP 回导工具")
    parser.add_argument("zip_path", help="备份 ZIP 文件路径")
    parser.add_argument("--dsn", required=True, help="目标 PostgreSQL DSN")
    parser.add_argument("--target-schema", required=True, help="目标 schema（自动创建）")
    parser.add_argument("--truncate", action="store_true",
                        help="导入前清空目标表（默认要求表为空）")
    args = parser.parse_args()

    with zipfile.ZipFile(args.zip_path) as zf:
        missing = [n for n in IMPORT_ORDER if n not in zf.namelist()]
        if missing:
            raise SystemExit(f"ZIP 缺少必要文件: {missing}")
        csv_data = {n: zf.read(n) for n in IMPORT_ORDER}

    with psycopg.connect(args.dsn, autocommit=True) as conn:
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {args.target_schema}")
        conn.execute(SCHEMA_DDL.format(schema=args.target_schema))

        if args.truncate:
            conn.execute(
                f"TRUNCATE {args.target_schema}.inspection_records, "
                f"{args.target_schema}.work_orders"
            )
        else:
            for table in ("work_orders", "inspection_records"):
                count = conn.execute(
                    f"SELECT count(*) FROM {args.target_schema}.{table}"
                ).fetchone()[0]
                if count:
                    raise SystemExit(
                        f"目标表 {args.target_schema}.{table} 非空（{count} 行），"
                        "如需覆盖请加 --truncate"
                    )

        with conn.cursor() as cur:
            for name in IMPORT_ORDER:
                table = name.split("_", 1)[1].removesuffix(".csv")
                with cur.copy(
                    f"COPY {args.target_schema}.{table} FROM STDIN "
                    "WITH (FORMAT csv, HEADER true)"
                ) as cp:
                    cp.write(csv_data[name])
                count = conn.execute(
                    f"SELECT count(*) FROM {args.target_schema}.{table}"
                ).fetchone()[0]
                print(f"已导入 {name} -> {args.target_schema}.{table}: {count} 行")

    print("恢复完成")


if __name__ == "__main__":
    main()
