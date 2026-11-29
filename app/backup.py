"""局部逻辑备份核心。

一致性方案（PostgreSQL 快照隔离）
--------------------------------
1. 用一个独立的“快照持有连接”开启 REPEATABLE READ 事务并执行
   pg_export_snapshot()，得到全库一致快照 ID，并保持该事务打开；
2. 每张表用独立工作连接并行导出，工作连接也开启 REPEATABLE READ，
   并以 SET TRANSACTION SNAPSHOT '<id>' 绑定到同一个快照；
3. 因此导出期间产线照常写入，两张表看到的都是导出开始时刻的同一版本；
4. 某张表失败后只重试该表：新连接重新绑定同一个快照（持有事务始终未提交），
   数据版本不变，仍读原快照；
5. 两张表都成功才打包 ZIP；任一表重试后仍失败，直接报错，不返回残缺备份。
"""
from __future__ import annotations

import io
import logging
import zipfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone

import psycopg
from psycopg import sql
from psycopg_pool import ConnectionPool

from app.schemas import BackupRequest, TableName

logger = logging.getLogger("backup_api")

# ZIP 内文件顺序即导入顺序：先父表（外键被引用方），后子表
TABLE_SPECS: dict[TableName, dict[str, object]] = {
    "work_orders": {
        "columns": ["id", "batch_no", "product_code", "quantity",
                    "status", "created_at"],
        "csv": "01_work_orders.csv",
    },
    "inspection_records": {
        "columns": ["id", "work_order_id", "batch_no", "inspector",
                    "result", "defect_note", "inspected_at"],
        "csv": "02_inspection_records.csv",
    },
}

MAX_ATTEMPTS = 2  # 初次 + 仅一次重试
FAULT_ROW_THRESHOLD = 4  # 结果集第 4 行注入失败，模拟“导出中途”失败


class ExportError(RuntimeError):
    """表导出最终失败（重试后仍失败）。"""

    def __init__(self, tables: list[str], attempts: int, last_error: str):
        self.tables = tables
        self.attempts = attempts
        self.last_error = last_error
        super().__init__(
            f"表 {','.join(tables)} 导出失败（已尝试 {attempts} 次）: {last_error}"
        )


@dataclass
class TableResult:
    table: TableName
    csv_buffer: io.BytesIO
    rows: int
    attempts: int
    csv_name: str


def _export_once(
    pool: ConnectionPool,
    snapshot_id: str,
    table: TableName,
    batch_no: str,
    inject_fault: bool,
) -> tuple[io.BytesIO, int]:
    """在独立连接上绑定指定快照，导出单张表的一个批次，返回 (CSV 字节流, 行数)。

    inject_fault=True 时在本事务置位 GUC，让数据库函数在第 4 行中断 COPY。
    """
    spec = TABLE_SPECS[table]
    columns: list[str] = spec["columns"]  # type: ignore[assignment]
    col_expr = sql.SQL(", ").join(map(sql.Identifier, columns))

    with pool.connection() as conn:
        # 工作事务：可重复读 + 绑定共享快照，保证与其他表读同一版本
        conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        conn.execute(
            sql.SQL("SET TRANSACTION SNAPSHOT TO {}").format(
                sql.Literal(snapshot_id)
            )
        )

        if inject_fault:
            # SET LOCAL 仅本事务有效，回滚后不会污染连接池中的连接。
            # 函数在结果集第 4 行抛错，真实中断本次 COPY。
            conn.execute("SELECT set_config('app.fail_table', %s, true)", (table,))

        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("SELECT count(*) FROM {} WHERE batch_no = %s").format(
                    sql.Identifier(table)
                ),
                (batch_no,),
            )
            row_count = cur.fetchone()[0]

            if inject_fault:
                # 窗口函数不能直接出现在 WHERE，先在子查询里按目标批次编号，
                # 再在外层让前 3 行通过、第 4 行触发 app_maybe_fail()，
                # 以此模拟“导出中途”失败。
                inner = sql.SQL(
                    "SELECT {cols}, row_number() OVER () AS rn "
                    "FROM {tbl} WHERE batch_no = %s"
                ).format(cols=col_expr, tbl=sql.Identifier(table))
                query = sql.SQL(
                    "COPY (SELECT {cols} FROM ({inner}) export_base "
                    "WHERE rn < {n} OR app_maybe_fail()) TO STDOUT "
                    "WITH (FORMAT csv, HEADER true)"
                ).format(
                    cols=col_expr,
                    inner=inner,
                    n=sql.Literal(FAULT_ROW_THRESHOLD),
                )
            else:
                query = sql.SQL(
                    "COPY (SELECT {cols} FROM {tbl} WHERE batch_no = %s) "
                    "TO STDOUT WITH (FORMAT csv, HEADER true)"
                ).format(cols=col_expr, tbl=sql.Identifier(table))

            buf = io.BytesIO()
            with cur.copy(query, (batch_no,)) as cp:
                for chunk in cp:
                    buf.write(chunk)
            buf.seek(0)

        conn.execute("COMMIT")

    logger.info(
        "表 %s 导出完成 batch=%s rows=%s snapshot=%s fault=%s",
        table, batch_no, row_count, snapshot_id, inject_fault,
    )
    return buf, row_count


def _export_with_retry(
    pool: ConnectionPool,
    snapshot_id: str,
    table: TableName,
    req: BackupRequest,
) -> TableResult:
    """单表导出，失败时只重试该表一次，重试仍绑定原快照。

    fail_times 语义（由 API 层控制每次尝试是否注入，DB 函数只管抛错）：
      * 1：仅第 1 次尝试注入 → 首次失败、重试成功；
      * 2：两次尝试都注入   → 重试仍失败，最终报错，不产生备份。
    """
    inject = req.fail_table == table
    fail_times = req.fail_times if inject else 0
    last_error: Exception | None = None

    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            # 每次尝试都是新事务、新连接，重新绑定同一个快照；
            # 是否注入故障只取决于当前尝试序号与 fail_times。
            buf, row_count = _export_once(
                pool, snapshot_id, table, req.batch_no,
                inject_fault=inject and attempt <= fail_times,
            )
            return TableResult(
                table=table,
                csv_buffer=buf,
                rows=row_count,
                attempts=attempt,
                csv_name=TABLE_SPECS[table]["csv"],  # type: ignore[arg-type]
            )
        except psycopg.Error as exc:
            last_error = exc
            logger.warning(
                "表 %s 第 %s 次导出失败 batch=%s: %s",
                table, attempt, req.batch_no, str(exc).strip(),
            )

    raise ExportError([table], MAX_ATTEMPTS, str(last_error).strip())


def export_batch(pool: ConnectionPool, req: BackupRequest) -> tuple[io.BytesIO, str, list[TableResult]]:
    """并行导出一个批次的两张表，返回 (ZIP 字节流, 快照 ID, 各表结果)。

    两张表全部成功才会生成 ZIP；任一表重试后仍失败则抛出 ExportError，
    调用方不会拿到任何残缺备份。
    """
    # 快照持有连接：整个导出期间保持事务打开，供工作连接（含重试）绑定
    with pool.connection() as holder:
        holder.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        snapshot_id = holder.execute("SELECT pg_export_snapshot()").fetchone()[0]
        logger.info("导出开始 batch=%s snapshot=%s", req.batch_no, snapshot_id)

        with ThreadPoolExecutor(max_workers=2, thread_name_prefix="export") as pool_exec:
            futures = {
                table: pool_exec.submit(
                    _export_with_retry, pool, snapshot_id, table, req
                )
                for table in TABLE_SPECS
            }

            results: list[TableResult] = []
            failures: list[ExportError] = []
            for table, future in futures.items():
                try:
                    results.append(future.result())
                except ExportError as exc:
                    failures.append(exc)

        if failures:
            # 事务随 with 退出回滚，快照释放；不打包、不返回任何文件
            failed_tables: list[str] = []
            for failure in failures:
                failed_tables.extend(failure.tables)
            logger.error(
                "导出终止 batch=%s 失败表=%s（不产生备份文件）",
                req.batch_no, failed_tables,
            )
            raise ExportError(
                failed_tables,
                max(f.attempts for f in failures),
                "; ".join(f.last_error for f in failures),
            )

        # 顺序固定：父表在前、子表在后，即 ZIP 内的导入顺序
        results.sort(key=lambda r: list(TABLE_SPECS).index(r.table))

        zip_buf = io.BytesIO()
        with zipfile.ZipFile(zip_buf, "w", zipfile.ZIP_DEFLATED) as zf:
            for result in results:
                zf.writestr(result.csv_name, result.csv_buffer.getvalue())
        zip_buf.seek(0)

    return zip_buf, snapshot_id, results


def count_batch_rows(pool: ConnectionPool, batch_no: str) -> dict[str, int]:
    with pool.connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM work_orders WHERE batch_no = %s",
                (batch_no,),
            )
            wo = cur.fetchone()[0]
            cur.execute(
                "SELECT count(*) FROM inspection_records WHERE batch_no = %s",
                (batch_no,),
            )
            ir = cur.fetchone()[0]
    return {"work_orders": wo, "inspection_records": ir}


def list_batches(pool: ConnectionPool) -> list[dict[str, object]]:
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT w.batch_no,
                   count(DISTINCT w.id)              AS work_order_count,
                   count(DISTINCT i.id)              AS inspection_count,
                   min(w.created_at)                 AS first_created_at
            FROM work_orders w
            LEFT JOIN inspection_records i ON i.batch_no = w.batch_no
            GROUP BY w.batch_no
            ORDER BY w.batch_no
            """
        )
        cols = [d.name for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def backup_filename(batch_no: str) -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"backup_{batch_no}_{stamp}.zip"
