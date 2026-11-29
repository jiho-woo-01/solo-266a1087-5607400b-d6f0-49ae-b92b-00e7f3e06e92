from typing import Literal

from pydantic import BaseModel, Field, model_validator

TableName = Literal["work_orders", "inspection_records"]


class BackupRequest(BaseModel):
    batch_no: str = Field(..., min_length=1, max_length=40,
                          description="要导出的批次号")
    fail_table: TableName | None = Field(
        default=None,
        description="模拟导出中途失败的表名（仅用于演练）",
    )
    fail_times: int | None = Field(
        default=None,
        ge=1,
        le=2,
        description="失败表每次尝试注入的失败次数：1=首次失败、重试成功；2=重试也失败",
    )

    @model_validator(mode="after")
    def _check_fail_params(self) -> "BackupRequest":
        if self.fail_times is not None and self.fail_table is None:
            raise ValueError("fail_times 必须与 fail_table 一起使用")
        if self.fail_table is not None and self.fail_times is None:
            self.fail_times = 1
        return self


class TableExportInfo(BaseModel):
    table: TableName
    rows: int
    attempts: int
    csv_file: str


class FreezeRequest(BaseModel):
    batch_no: str = Field(
        ..., min_length=1, max_length=40, description="要冻结/解冻的批次号"
    )
    reason: str | None = Field(
        default=None, max_length=200, description="冻结原因（可选，仅登记用）"
    )


class FreezeStatus(BaseModel):
    batch_no: str
    frozen: bool = True
    reason: str | None = None
    frozen_by: str
    frozen_at: str


class BackupResponse(BaseModel):
    batch_no: str
    snapshot_id: str
    exported_at: str
    tables: list[TableExportInfo]
    zip_file: str
