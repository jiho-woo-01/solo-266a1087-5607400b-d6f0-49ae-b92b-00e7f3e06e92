"""按批次号冻结/解冻写入。

职责与机制
----------
数据库内的强制逻辑（触发器 + 咨询锁 + 冻结登记表）见
``db/init/04_batch_freeze.sql``，本模块只负责：

1. 冻结时通过一个**独立的守护连接**持有该批次的排他会话级咨询锁。
   ``pg_advisory_lock`` 与业务写事务的共享事务咨询锁互斥，因此调用会
   阻塞到在途同批写入全部结束；锁在守护连接存活期间持续持有，冻结期间
   任何新写入（含冻结前开启的老事务）在触发器内申请共享锁都会立即失败。
2. 把冻结事实写入 ``batch_write_freezes`` 表。该表是持久化事实来源，
   服务/数据库重启后状态不丢；启动时按表中记录重新持有守护锁。
3. 解冻时先删登记表行、再释放咨询锁；此后新事务可正常写入。
4. 后台守护线程定期巡检：守护连接异常掉线（如数据库重启）后自动重连并
   重新持锁，巡检期间登记表仍在，触发器的第二道检查继续拒绝写入。

同批次的冻结/解冻请求在进程内串行化；不同批次使用不同锁键，互不阻塞，
冻结等待期间其他批次的读写完全正常。
"""
from __future__ import annotations

import logging
import threading
from dataclasses import dataclass
from datetime import datetime, timezone

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from app.config import get_settings

logger = logging.getLogger("backup_api")


class FreezeBusyError(RuntimeError):
    """在途同批写入在超时时间内未结束，冻结未生效。"""


class BatchNotFrozenError(RuntimeError):
    """解冻目标批次当前未冻结。"""


@dataclass
class _Guard:
    """一个冻结批次对应的守护连接与其持有的咨询锁键。"""

    conn: psycopg.Connection
    key: int


_guards: dict[str, _Guard] = {}
_state_lock = threading.RLock()
_op_locks: dict[str, threading.Lock] = {}
_watchdog: threading.Thread | None = None
_stop_event = threading.Event()


def _op_lock(batch_no: str) -> threading.Lock:
    with _state_lock:
        lock = _op_locks.get(batch_no)
        if lock is None:
            lock = threading.Lock()
            _op_locks[batch_no] = lock
        return lock


def _lock_key(pool: ConnectionPool, batch_no: str) -> int:
    with pool.connection() as conn:
        row = conn.execute(
            "SELECT app_batch_lock_key(%s)", (batch_no,)
        ).fetchone()
    return int(row[0])


def _read_registry(pool: ConnectionPool, batch_no: str) -> dict | None:
    with pool.connection() as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            row = cur.execute(
                "SELECT batch_no, reason, frozen_by, frozen_at "
                "FROM batch_write_freezes WHERE batch_no = %s",
                (batch_no,),
            ).fetchone()
    return dict(row) if row else None


def _acquire_guard(
    key: int, *, wait: bool, timeout_ms: int
) -> psycopg.Connection:
    """打开独立守护连接并持有排他会话级咨询锁。

    wait=True 时阻塞等待在途同批写事务结束（受 lock_timeout 限制）；
    wait=False 用于启动恢复/巡检，预期锁立即可得。
    """
    settings = get_settings()
    conn = psycopg.connect(settings.database_url, autocommit=True)
    try:
        conn.execute(f"SET lock_timeout = {int(timeout_ms)}")
        if wait:
            conn.execute("SELECT pg_advisory_lock(%s)", (key,))
        else:
            # 恢复场景：旧守护连接已死，其会话锁已由 PG 自动释放
            ok = conn.execute(
                "SELECT pg_try_advisory_lock(%s)", (key,)
            ).fetchone()[0]
            if not ok:
                raise RuntimeError("恢复冻结守护锁失败：锁仍被其他会话持有")
        return conn
    except psycopg.Error:
        conn.close()
        raise


def _release_guard(batch_no: str) -> None:
    with _state_lock:
        guard = _guards.pop(batch_no, None)
    if guard is None:
        return
    try:
        guard.conn.execute(
            "SELECT pg_advisory_unlock(%s)", (guard.key,)
        )
    finally:
        guard.conn.close()
    logger.info("批次 %s 守护咨询锁已释放", batch_no)


def _is_lock_held(guard: _Guard) -> bool:
    # bigint 咨询锁在 pg_locks 中拆为 classid(高32位)/objid(低32位)
    high = (guard.key >> 32) & 0xFFFFFFFF
    low = guard.key & 0xFFFFFFFF
    try:
        row = guard.conn.execute(
            "SELECT count(*) FROM pg_locks "
            "WHERE locktype = 'advisory' AND granted "
            "AND pid = pg_backend_pid() "
            "AND classid = %s AND objid = %s AND objsubid = 1",
            (high, low),
        ).fetchone()
        return int(row[0]) == 1
    except psycopg.Error:
        return False


def freeze_batch(
    pool: ConnectionPool, batch_no: str, reason: str | None
) -> tuple[dict, bool]:
    """冻结一个批次，返回 (冻结状态, 是否本次新建)。

    已冻结时幂等返回当前状态；在途写入超过 FREEZE_LOCK_TIMEOUT_MS 未结束
    时抛 FreezeBusyError，冻结不生效。
    """
    settings = get_settings()
    with _op_lock(batch_no):
        existing = _read_registry(pool, batch_no)
        if existing is not None:
            # 幂等：登记表在但守护连接缺失（极端情况）时补齐守护锁
            with _state_lock:
                guard = _guards.get(batch_no)
            if guard is None or not _is_lock_held(guard):
                key = _lock_key(pool, batch_no)
                conn = _acquire_guard(
                    key, wait=True,
                    timeout_ms=settings.freeze_lock_timeout_ms,
                )
                with _state_lock:
                    _guards[batch_no] = _Guard(conn, key)
            logger.info("批次 %s 已处于冻结状态，幂等返回", batch_no)
            return _serialize(existing), False

        key = _lock_key(pool, batch_no)
        try:
            # 排他会话锁：等待所有在途同批写事务（持共享锁）结束
            conn = _acquire_guard(
                key, wait=True,
                timeout_ms=settings.freeze_lock_timeout_ms,
            )
        except psycopg.Error as exc:
            if exc.sqlstate == "55P03":  # lock_not_available / lock_timeout
                raise FreezeBusyError(
                    f"批次 {batch_no} 存在超过 "
                    f"{settings.freeze_lock_timeout_ms}ms 未结束的写入事务，"
                    "冻结未生效，请稍后重试"
                ) from exc
            raise

        try:
            with pool.connection() as db:
                db.execute(
                    "INSERT INTO batch_write_freezes (batch_no, reason) "
                    "VALUES (%s, %s)",
                    (batch_no, reason),
                )
        except psycopg.Error:
            try:
                conn.execute(
                    "SELECT pg_advisory_unlock(%s)", (key,)
                )
            finally:
                conn.close()
            raise

        with _state_lock:
            _guards[batch_no] = _Guard(conn, key)

        logger.info("批次 %s 已冻结 reason=%s", batch_no, reason)
        status = _read_registry(pool, batch_no)
        assert status is not None
        return _serialize(status), True


def unfreeze_batch(pool: ConnectionPool, batch_no: str) -> dict:
    """解冻一个批次；未冻结时抛 BatchNotFrozenError。"""
    with _op_lock(batch_no):
        existing = _read_registry(pool, batch_no)
        if existing is None:
            raise BatchNotFrozenError(batch_no)

        # 先删登记表行（触发器第二道检查随之放行），再释放排他锁
        with pool.connection() as conn:
            conn.execute(
                "DELETE FROM batch_write_freezes WHERE batch_no = %s",
                (batch_no,),
            )
        _release_guard(batch_no)
        logger.info("批次 %s 已解冻，新事务可正常写入", batch_no)
        return _serialize(existing)


def list_frozen_batches(pool: ConnectionPool) -> list[dict]:
    with pool.connection() as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            rows = cur.execute(
                "SELECT batch_no, reason, frozen_by, frozen_at "
                "FROM batch_write_freezes ORDER BY frozen_at, batch_no"
            ).fetchall()
    return [_serialize(dict(r)) for r in rows]


def get_frozen_batch(pool: ConnectionPool, batch_no: str) -> dict | None:
    row = _read_registry(pool, batch_no)
    return _serialize(row) if row else None


def _serialize(row: dict) -> dict:
    frozen_at = row["frozen_at"]
    if isinstance(frozen_at, datetime):
        frozen_at = frozen_at.astimezone(timezone.utc).isoformat()
    return {
        "batch_no": row["batch_no"],
        "reason": row.get("reason"),
        "frozen_by": row["frozen_by"],
        "frozen_at": frozen_at,
    }


def start_freeze_service(pool: ConnectionPool) -> None:
    """启动期按登记表恢复全部守护锁，并开启断线自愈巡检线程。"""
    global _watchdog, _stop_event
    _stop_event = threading.Event()
    _reconcile(pool)

    interval = get_settings().freeze_watchdog_interval_s

    def _watch() -> None:
        while not _stop_event.wait(interval):
            try:
                _reconcile(pool)
            except Exception:  # pragma: no cover - 巡检容错，不使线程退出
                logger.exception("冻结守护巡检异常")

    _watchdog = threading.Thread(
        target=_watch, name="freeze-watchdog", daemon=True
    )
    _watchdog.start()
    logger.info("批次冻结守护服务已启动（巡检间隔 %ss）", interval)


def stop_freeze_service() -> None:
    """关闭期释放全部守护连接（登记表中的冻结行保留，重启后自动恢复）。"""
    global _watchdog
    if _stop_event is not None:
        _stop_event.set()
    if _watchdog is not None:
        _watchdog.join(timeout=5)
        _watchdog = None
    with _state_lock:
        batches = list(_guards)
    for batch_no in batches:
        try:
            _release_guard(batch_no)
        except Exception:  # pragma: no cover - 关闭容错
            logger.exception("释放批次 %s 守护锁异常", batch_no)
    logger.info("批次冻结守护服务已停止（冻结登记保留在库中）")


def _reconcile(pool: ConnectionPool) -> None:
    """按登记表校正内存守护状态：缺失的补锁、多余的释放、掉线的重连。"""
    with pool.connection() as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            rows = cur.execute(
                "SELECT batch_no FROM batch_write_freezes"
            ).fetchall()
    registered = {r["batch_no"] for r in rows}

    # 登记表里有、内存里没有或连接已失效：（重新）持锁
    for batch_no in registered:
        with _state_lock:
            guard = _guards.get(batch_no)
        if guard is not None and _is_lock_held(guard):
            continue
        if guard is not None:
            logger.warning("批次 %s 守护连接失效，准备重连持锁", batch_no)
            try:
                guard.conn.close()
            except psycopg.Error:
                pass
            with _state_lock:
                _guards.pop(batch_no, None)
        key = _lock_key(pool, batch_no)
        gconn = _acquire_guard(key, wait=False, timeout_ms=0)
        with _state_lock:
            _guards[batch_no] = _Guard(gconn, key)
        logger.info("批次 %s 冻结守护锁已（重新）持有", batch_no)

    # 内存里有、登记表里没有（异常残留）：释放
    with _state_lock:
        stale = [b for b in _guards if b not in registered]
    for batch_no in stale:
        logger.warning("批次 %s 无冻结登记但存在守护锁，执行清理", batch_no)
        _release_guard(batch_no)
