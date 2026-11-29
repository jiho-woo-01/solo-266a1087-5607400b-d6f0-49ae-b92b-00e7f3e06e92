import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Path, Response
from fastapi.responses import JSONResponse

from app.backup import (
    ExportError,
    backup_filename,
    count_batch_rows,
    export_batch,
    list_batches,
)
from app.db import close_pool, get_pool, init_pool
from app.freeze import (
    BatchNotFrozenError,
    FreezeBusyError,
    freeze_batch,
    get_frozen_batch,
    list_frozen_batches,
    start_freeze_service,
    stop_freeze_service,
    unfreeze_batch,
)
from app.schemas import (
    BackupRequest,
    BackupResponse,
    FreezeRequest,
    FreezeStatus,
    TableExportInfo,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("backup_api")


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_pool()
    # 按库中登记表恢复冻结守护锁，并启动断线自愈巡检
    start_freeze_service(get_pool())
    yield
    stop_freeze_service()
    close_pool()


app = FastAPI(
    title="PostgreSQL 批次局部逻辑备份 API",
    version="1.0.0",
    description=(
        "按批次号并行导出工单与检验记录，两张表基于导出开始时的同一快照取数；"
        "单表失败仅重试该表一次（仍读原快照），两表全部成功才返回 ZIP。"
    ),
    lifespan=lifespan,
)


@app.get("/health")
def health() -> dict[str, str]:
    try:
        with get_pool().connection() as conn:
            conn.execute("SELECT 1")
    except Exception as exc:  # pragma: no cover - 依赖故障路径
        return JSONResponse(
            status_code=503, content={"status": "unhealthy", "detail": str(exc)}
        )
    return {"status": "ok"}


@app.get("/api/v1/batches", summary="列出可导出的批次（含行数）")
def get_batches() -> dict[str, list[dict[str, object]]]:
    return {"batches": list_batches(get_pool())}


@app.post(
    "/api/v1/backups",
    response_model=BackupResponse,
    summary="按批次号导出 ZIP（两表同一快照，并行导出）",
    responses={
        200: {"content": {"application/zip": {}}},
        500: {"description": "重试后仍有表导出失败，不返回任何备份文件"},
        404: {"description": "批次不存在"},
    },
)
def create_backup(req: BackupRequest):
    pool = get_pool()

    counts = count_batch_rows(pool, req.batch_no)
    if counts["work_orders"] == 0 and counts["inspection_records"] == 0:
        raise HTTPException(status_code=404, detail=f"批次 {req.batch_no} 不存在或无数据")

    try:
        zip_buf, snapshot_id, results = export_batch(pool, req)
    except ExportError as exc:
        # 明确指出失败的表；接口不返回残缺备份
        logger.error("备份失败 batch=%s tables=%s", req.batch_no, exc.tables)
        raise HTTPException(
            status_code=500,
            detail={
                "error": "export_failed",
                "batch_no": req.batch_no,
                "failed_tables": exc.tables,
                "attempts": exc.attempts,
                "message": (
                    f"表 {','.join(exc.tables)} 重试后仍导出失败，"
                    f"本次备份未生成任何文件；最后错误: {exc.last_error}"
                ),
            },
        )

    filename = backup_filename(req.batch_no)
    table_infos = [
        TableExportInfo(
            table=r.table,
            rows=r.rows,
            attempts=r.attempts,
            csv_file=r.csv_name,
        )
        for r in results
    ]
    meta = BackupResponse(
        batch_no=req.batch_no,
        snapshot_id=snapshot_id,
        exported_at=datetime.now(timezone.utc).isoformat(),
        tables=table_infos,
        zip_file=filename,
    )

    # 元数据放响应头（JSON），body 只放 ZIP，避免 multipart
    return Response(
        content=zip_buf.getvalue(),
        media_type="application/zip",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "X-Backup-Metadata": meta.model_dump_json(),
            "X-Snapshot-Id": snapshot_id,
        },
    )


@app.post(
    "/api/v1/batches/{batch_no}/freeze",
    response_model=FreezeStatus,
    summary="按批次号冻结写入（等待在途同批写入结束后生效，重启后保持）",
    responses={
        200: {"description": "批次已处于冻结状态，幂等返回当前状态"},
        201: {"description": "本次请求新建冻结"},
        409: {"description": "在途同批写入超时未结束，冻结未生效"},
    },
)
def freeze_one(
    batch_no: str = Path(..., min_length=1, max_length=40),
    req: FreezeRequest | None = None,
):
    if req is not None and req.batch_no != batch_no:
        raise HTTPException(
            status_code=400,
            detail="路径批次号与请求体 batch_no 不一致",
        )
    reason = req.reason if req is not None else None
    try:
        status, created = freeze_batch(get_pool(), batch_no, reason)
    except FreezeBusyError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    return JSONResponse(status, status_code=201 if created else 200)


@app.delete(
    "/api/v1/batches/{batch_no}/freeze",
    response_model=FreezeStatus,
    summary="解冻批次（删除冻结登记并释放守护锁，新事务可照常写入）",
    responses={404: {"description": "批次当前未冻结"}},
)
def unfreeze_one(batch_no: str = Path(..., min_length=1, max_length=40)):
    try:
        return unfreeze_batch(get_pool(), batch_no)
    except BatchNotFrozenError:
        raise HTTPException(
            status_code=404, detail=f"批次 {batch_no} 当前未冻结"
        )


@app.get(
    "/api/v1/batches/{batch_no}/freeze",
    response_model=FreezeStatus,
    summary="查询单个批次的冻结状态",
    responses={404: {"description": "批次未冻结"}},
)
def get_freeze(batch_no: str = Path(..., min_length=1, max_length=40)):
    status = get_frozen_batch(get_pool(), batch_no)
    if status is None:
        raise HTTPException(
            status_code=404, detail=f"批次 {batch_no} 未冻结"
        )
    return status


@app.get(
    "/api/v1/frozen-batches",
    summary="列出所有冻结批次",
)
def list_freeze() -> dict[str, list[dict[str, object]]]:
    return {"frozen_batches": list_frozen_batches(get_pool())}
