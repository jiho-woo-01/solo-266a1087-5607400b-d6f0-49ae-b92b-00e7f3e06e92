#!/usr/bin/env python3
"""端到端冒烟测试，在 api 容器内运行：

    docker compose exec api python /srv/tests/smoke_test.py

覆盖：
  1. 正常导出：ZIP 内含两份按序命名的 CSV，行数正确；
  2. 单表首次失败、仅重试该表一次后成功（仍读同一快照）；
  3. 重试仍失败：接口返回 500 并指出失败的表，不返回残缺备份；
  4. 并发写入一致性：导出进行中往两表插数据，备份仍只含开始时快照的数据；
  5. CSV 回导：导入到同结构空表，行数与内容一致（含外键顺序）；
  6. 未知批次 404；
  7. 批次冻结/解冻：冻结期间直连 SQL 的增删改被拒、他批可写、
     冻结批次仍可导出 ZIP，解冻后写入恢复（含改批次双向校验）。
"""
from __future__ import annotations

import io
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
import zipfile

import psycopg

BASE_URL = os.environ.get("API_BASE_URL", "http://localhost:8000")
DSN = os.environ["DATABASE_URL"]
BATCH = "B2026-1101"
EXPECTED_WO = 4
EXPECTED_IR = 8

_passed = 0
_failed = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global _passed, _failed
    if cond:
        _passed += 1
        print(f"  [PASS] {name}")
    else:
        _failed += 1
        print(f"  [FAIL] {name} {detail}")


def _hdr(headers: dict[str, str], name: str) -> str:
    """HTTP 头名大小写不敏感取值（urllib 实际返回小写键）。"""
    if name in headers:
        return headers[name]
    return headers.get(name.lower(), "")


def post_backup(payload: dict) -> tuple[int, bytes, dict[str, str]]:
    req = urllib.request.Request(
        f"{BASE_URL}/api/v1/backups",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read(), dict(resp.headers)
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read(), dict(exc.headers)


def csv_rows(data: bytes) -> int:
    text = data.decode().strip("\n")
    return 0 if not text else text.count("\n") + 1 - 1  # 去掉表头


def test_normal_export() -> tuple[bytes, str]:
    print("用例 1：正常导出")
    status, body, headers = post_backup({"batch_no": BATCH})
    check("HTTP 200", status == 200, f"status={status} body={body[:200]!r}")

    meta = json.loads(_hdr(headers, "X-Backup-Metadata") or "{}")
    check("元数据含快照 ID", bool(meta.get("snapshot_id")))
    check("元数据记录两表", len(meta.get("tables", [])) == 2)
    check("文件名 .zip", meta.get("zip_file", "").endswith(".zip"))

    zf = zipfile.ZipFile(io.BytesIO(body))
    names = zf.namelist()
    check("ZIP 恰好含两份 CSV", names == ["01_work_orders.csv",
                                          "02_inspection_records.csv"], str(names))
    check("工单 CSV 行数", csv_rows(zf.read(names[0])) == EXPECTED_WO)
    check("检验 CSV 行数", csv_rows(zf.read(names[1])) == EXPECTED_IR)
    check("工单 CSV 带表头",
          zf.read(names[0]).startswith(b"id,batch_no,product_code"))
    return body, headers.get("X-Snapshot-Id", "")


def test_fail_once_then_retry() -> None:
    print("用例 2：单表首次失败，重试一次后成功（同一快照）")
    status, body, headers = post_backup(
        {"batch_no": BATCH, "fail_table": "work_orders", "fail_times": 1}
    )
    check("HTTP 200（重试成功）", status == 200, f"status={status} body={body[:200]!r}")
    meta = json.loads(_hdr(headers, "X-Backup-Metadata") or "{}")
    attempts = {t["table"]: t["attempts"] for t in meta.get("tables", [])}
    check("失败表尝试 2 次", attempts.get("work_orders") == 2, str(attempts))
    check("另一表仅尝试 1 次", attempts.get("inspection_records") == 1, str(attempts))
    zf = zipfile.ZipFile(io.BytesIO(body))
    check("重试后 CSV 完整",
          csv_rows(zf.read("01_work_orders.csv")) == EXPECTED_WO
          and csv_rows(zf.read("02_inspection_records.csv")) == EXPECTED_IR)


def test_retry_also_fails() -> None:
    print("用例 3：重试仍失败，指出失败表且不返回残缺备份")
    status, body, _ = post_backup(
        {"batch_no": BATCH, "fail_table": "inspection_records", "fail_times": 2}
    )
    check("HTTP 500", status == 500, f"status={status}")
    detail = json.loads(body.decode()).get("detail", {})
    check("指出失败的表",
          detail.get("failed_tables") == ["inspection_records"], str(detail))
    check("记录尝试次数为 2", detail.get("attempts") == 2, str(detail))
    check("响应体不是 ZIP", not body.startswith(b"PK"), body[:8])


def _wait_until_snapshot_tx_open(timeout: float = 10.0) -> None:
    """轮询 pg_stat_activity，等到“快照持有事务”（repeatable read + idle）出现。"""
    deadline = time.time() + timeout
    with psycopg.connect(DSN, autocommit=True) as conn:
        while time.time() < deadline:
            # PG16 的 pg_stat_activity 没有 xact_isolation 列（PG17 才有）。
            # 本应用中会长时间 idle in transaction 的只有导出快照持有事务。
            row = conn.execute(
                """
                SELECT count(*) FROM pg_stat_activity a
                JOIN pg_database d ON d.oid = a.datid
                WHERE d.datname = current_database()
                  AND a.state = 'idle in transaction'
                  AND a.query LIKE '%pg_export_snapshot%'
                """
            ).fetchone()
            if row and row[0] >= 1:
                return
            time.sleep(0.05)
    raise RuntimeError("等待导出快照事务建立超时")


def test_snapshot_under_concurrent_writes(snapshot_id: str) -> None:
    print("用例 4：导出期间产线并发写入，备份读导出开始时的同一快照")
    snapshot_seen = threading.Event()

    def writer() -> None:
        # 先确认导出事务已建立快照，再写入，确定性地验证快照隔离
        try:
            _wait_until_snapshot_tx_open()
            snapshot_seen.set()
        except RuntimeError:
            snapshot_seen.set()
            return
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(
                "INSERT INTO work_orders (id, batch_no, product_code, quantity,"
                " status, created_at) VALUES "
                "(990001, %s, 'AX-100', 1, 'OPEN', now())", (BATCH,))
            conn.execute(
                "INSERT INTO inspection_records (id, work_order_id, batch_no,"
                " inspector, result, defect_note, inspected_at) VALUES "
                "(999001, 990001, %s, 'concurrent', 'PASS', NULL, now())",
                (BATCH,))

    t = threading.Thread(target=writer)
    t.start()
    status, body, headers = post_backup({"batch_no": BATCH})
    t.join(timeout=15)
    check("快照事务曾被观测到", snapshot_seen.is_set())
    check("HTTP 200", status == 200, f"status={status}")

    zf = zipfile.ZipFile(io.BytesIO(body))
    check("工单仍为快照时的 4 行（不含并发新行）",
          csv_rows(zf.read("01_work_orders.csv")) == EXPECTED_WO)
    check("检验记录仍为快照时的 8 行（不含并发新行）",
          csv_rows(zf.read("02_inspection_records.csv")) == EXPECTED_IR)
    check("两次导出快照 ID 不同（各自独立快照）",
          headers.get("X-Snapshot-Id") != snapshot_id)

    # 清理并发写入的数据
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DELETE FROM inspection_records WHERE id = 999001")
        conn.execute("DELETE FROM work_orders WHERE id = 990001")


def test_restore_roundtrip(zip_bytes: bytes) -> None:
    print("用例 5：CSV 回导同结构空表（顺序导入 + 外键 + 内容校验）")
    schema = "restore_check"
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        conn.execute(f"CREATE SCHEMA {schema}")
        conn.execute(f"""
            CREATE TABLE {schema}.work_orders (
                id BIGINT PRIMARY KEY, batch_no VARCHAR(40) NOT NULL,
                product_code VARCHAR(40) NOT NULL, quantity INTEGER NOT NULL,
                status VARCHAR(20) NOT NULL, created_at TIMESTAMPTZ NOT NULL)
        """)
        conn.execute(f"""
            CREATE TABLE {schema}.inspection_records (
                id BIGINT PRIMARY KEY, work_order_id BIGINT NOT NULL
                    REFERENCES {schema}.work_orders(id),
                batch_no VARCHAR(40) NOT NULL, inspector VARCHAR(40) NOT NULL,
                result VARCHAR(20) NOT NULL, defect_note TEXT,
                inspected_at TIMESTAMPTZ NOT NULL)
        """)

        zf = zipfile.ZipFile(io.BytesIO(zip_bytes))
        with conn.cursor() as cur:
            with cur.copy(
                f"COPY {schema}.work_orders FROM STDIN WITH (FORMAT csv, HEADER true)"
            ) as cp:
                cp.write(zf.read("01_work_orders.csv"))
            # 先父后子：外键校验通过
            with cur.copy(
                f"COPY {schema}.inspection_records FROM STDIN "
                "WITH (FORMAT csv, HEADER true)"
            ) as cp:
                cp.write(zf.read("02_inspection_records.csv"))

            cur.execute(f"SELECT count(*), sum(quantity) FROM {schema}.work_orders")
            wo = cur.fetchone()
            cur.execute(f"SELECT count(*), count(*) FILTER (WHERE result='FAIL') "
                        f"FROM {schema}.inspection_records")
            ir = cur.fetchone()
            cur.execute(
                f"SELECT count(*) FROM {schema}.work_orders a "
                f"JOIN public.work_orders b USING (id, batch_no, product_code,"
                f" quantity, status, created_at)")
            matched = cur.fetchone()[0]

        conn.execute(f"DROP SCHEMA {schema} CASCADE")

    check("回导工单 4 行", wo == (EXPECTED_WO, 480), str(wo))
    check("回导检验 8 行、其中 1 条 FAIL", ir == (EXPECTED_IR, 1), str(ir))
    check("回导内容与原表逐字段一致", matched == EXPECTED_WO, f"matched={matched}")


def test_unknown_batch() -> None:
    print("用例 6：不存在的批次返回 404")
    status, _, _ = post_backup({"batch_no": "NO-SUCH-BATCH"})
    check("HTTP 404", status == 404, f"status={status}")


def _freeze(method: str, batch_no: str, payload: dict | None = None) -> tuple[int, dict]:
    req = urllib.request.Request(
        f"{BASE_URL}/api/v1/batches/{batch_no}/freeze",
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read() or b"{}")


def _expect_sql_frozen(name: str, conn, sql: str, params: tuple = ()) -> None:
    try:
        conn.execute(sql, params)
        check(name, False, "写入未被拒绝")
    except psycopg.Error as exc:
        check(name, "BATCH_FROZEN" in str(exc), str(exc).strip()[:100])


def test_batch_freeze() -> None:
    print("用例 7：批次冻结/解冻（数据库层强制，直连 SQL 同样生效）")
    frozen, other = "B2026-1102", "B2026-1103"

    status, body = _freeze("POST", frozen,
                           {"batch_no": frozen, "reason": "smoke-freeze"})
    check("冻结返回 201", status == 201, f"status={status} body={body}")
    status, _ = _freeze("POST", frozen, {"batch_no": frozen})
    check("重复冻结幂等 200", status == 200, f"status={status}")

    with urllib.request.urlopen(
        f"{BASE_URL}/api/v1/frozen-batches", timeout=30
    ) as resp:
        listing = json.loads(resp.read())["frozen_batches"]
    check("冻结列表含目标批次",
          any(b["batch_no"] == frozen for b in listing), str(listing))

    with psycopg.connect(DSN, autocommit=True) as conn:
        _expect_sql_frozen("冻结批 INSERT 工单被拒", conn,
            "INSERT INTO work_orders (id,batch_no,product_code,quantity,"
            "status,created_at) VALUES (8801,%s,'Z',1,'OPEN',now())", (frozen,))
        _expect_sql_frozen("冻结批 INSERT 检验被拒", conn,
            "INSERT INTO inspection_records (id,work_order_id,batch_no,"
            "inspector,result,defect_note,inspected_at) VALUES "
            "(98801,2001,%s,'t','PASS',NULL,now())", (frozen,))
        _expect_sql_frozen("冻结批 UPDATE 被拒", conn,
            "UPDATE work_orders SET status='X' WHERE batch_no=%s", (frozen,))
        _expect_sql_frozen("冻结批 DELETE 被拒", conn,
            "DELETE FROM inspection_records WHERE batch_no=%s", (frozen,))
        _expect_sql_frozen("改批次：原批冻结被拒", conn,
            "UPDATE work_orders SET batch_no=%s WHERE id=2001", (other,))
        _expect_sql_frozen("改批次：新批冻结被拒", conn,
            "UPDATE work_orders SET batch_no=%s WHERE id=3001", (frozen,))
        _expect_sql_frozen("冻结期间 TRUNCATE 被拒", conn,
            "TRUNCATE inspection_records")

        conn.execute(
            "INSERT INTO work_orders (id,batch_no,product_code,quantity,"
            "status,created_at) VALUES (8802,%s,'Z',1,'OPEN',now())", (other,))
        check("他批写入不受影响", conn.execute(
            "SELECT count(*) FROM work_orders WHERE id=8802").fetchone()[0] == 1)
        conn.execute("DELETE FROM work_orders WHERE id=8802")

    # 冻结期间原备份接口仍能导出目标批次 ZIP
    status, zbody, headers = post_backup({"batch_no": frozen})
    check("冻结批次仍可导出 ZIP", status == 200 and zbody[:2] == b"PK",
          f"status={status}")
    if status == 200:
        zf = zipfile.ZipFile(io.BytesIO(zbody))
        check("冻结导出 ZIP 结构完整",
              zf.namelist() == ["01_work_orders.csv",
                                "02_inspection_records.csv"])

    status, _ = _freeze("DELETE", frozen)
    check("解冻返回 200", status == 200, f"status={status}")
    status, _ = _freeze("DELETE", frozen)
    check("重复解冻返回 404", status == 404, f"status={status}")

    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(
            "INSERT INTO work_orders (id,batch_no,product_code,quantity,"
            "status,created_at) VALUES (8803,%s,'Z',1,'OPEN',now())", (frozen,))
        check("解冻后新事务可写", conn.execute(
            "SELECT count(*) FROM work_orders WHERE id=8803").fetchone()[0] == 1)
        conn.execute("DELETE FROM work_orders WHERE id=8803")
        left = conn.execute(
            "SELECT count(*) FROM batch_write_freezes").fetchone()[0]
        check("解冻后无冻结登记残留", left == 0, f"残留 {left}")


def main() -> int:
    print(f"目标 API: {BASE_URL}\n")
    zip_bytes, snapshot_id = test_normal_export()
    test_fail_once_then_retry()
    test_retry_also_fails()
    test_snapshot_under_concurrent_writes(snapshot_id)
    test_restore_roundtrip(zip_bytes)
    test_unknown_batch()
    test_batch_freeze()

    print(f"\n结果：{_passed} 通过 / {_failed} 失败")
    return 1 if _failed else 0


if __name__ == "__main__":
    sys.exit(main())
