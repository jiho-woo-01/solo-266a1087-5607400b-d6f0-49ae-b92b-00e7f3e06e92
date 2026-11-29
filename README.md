# 批次级 PostgreSQL 局部逻辑备份 API

面向演练库场景：运维填入**批次号**，服务并行导出该批次的**工单**（`work_orders`）
与**检验记录**（`inspection_records`），打包为 ZIP（内含两份可按顺序导入同结构空表的
CSV）。导出期间产线照常写入，两张表始终基于**导出开始时的同一快照**取数。

## 一、一致性与重试机制

```
                 ┌─────────────────────────────────────────────┐
                 │ 快照持有连接（REPEATABLE READ）              │
                 │ BEGIN → pg_export_snapshot() → 快照保持打开  │
                 └───────────────┬─────────────────────────────┘
                                 │ 同一 snapshot_id
              ┌──────────────────┴───────────────────┐
              ▼                                       ▼
   工作连接 A（线程1）                        工作连接 B（线程2）
   REPEATABLE READ                           REPEATABLE READ
   SET TRANSACTION SNAPSHOT '<id>'           SET TRANSACTION SNAPSHOT '<id>'
   COPY work_orders → CSV                    COPY inspection_records → CSV
```

1. **同一快照**：快照持有事务调用 `pg_export_snapshot()` 得到快照 ID，两张表的工作
   连接都用 `SET TRANSACTION SNAPSHOT` 绑定它，因此看到的是导出开始时刻的同一数据版本；
   导出期间产线的新写入不会进入备份。
2. **并行导出**：两张表在两个线程、两个独立连接上同时 COPY。
3. **单表失败只重试该表一次**：重试是新连接、新事务，但重新绑定**同一个仍被持有的
   快照**，所以重试读到的数据版本与首次完全一致；另一张表已成功的结果不受影响。
4. **不返回残缺备份**：任一表重试后仍失败 → 接口返回 500 并指出失败的表，不生成 ZIP；
   只有两张表都成功才打包返回。
5. ZIP 内文件按导入顺序命名：`01_work_orders.csv`（父表）→
   `02_inspection_records.csv`（子表，含外键）。

## 二、目录结构

```
.
├── app/                    # FastAPI 应用
│   ├── main.py             # 路由：/health、/api/v1/batches、/api/v1/backups、冻结 API
│   ├── backup.py           # 快照、并行导出、单表重试、ZIP 打包
│   ├── freeze.py           # 批次冻结/解冻：守护咨询锁、持久化恢复、断线自愈
│   ├── db.py               # psycopg3 连接池
│   ├── schemas.py          # 请求/响应模型
│   └── config.py
├── db/init/                # 容器首次启动自动执行（按文件名排序）
│   ├── 01_schema.sql       # 两张表 + 索引 + 外键
│   ├── 02_fault_injection.sql  # app_maybe_fail() 故障注入函数
│   ├── 03_seed.sql         # 三个批次的示例数据
│   └── 04_batch_freeze.sql # 冻结登记表、咨询锁键函数、写保护触发器
├── scripts/restore.py      # ZIP 回导同结构空表
├── tests/smoke_test.py     # 容器内端到端冒烟测试（含冻结用例）
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## 三、快速开始

```bash
docker compose up -d --build
docker compose logs -f api          # 看到“数据库连接池已初始化”即就绪
curl -s http://localhost:8000/health
curl -s http://localhost:8000/api/v1/batches | python3 -m json.tool
```

内置三个示例批次：`B2026-1101`、`B2026-1102`、`B2026-1103`，每批 4 张工单、
8 条检验记录。

### 正常导出

```bash
curl -sS -OJ \
  -H 'Content-Type: application/json' \
  -d '{"batch_no":"B2026-1101"}' \
  http://localhost:8000/api/v1/backups
unzip -l backup_B2026-1101_*.zip
#  01_work_orders.csv
#  02_inspection_records.csv
```

元数据（快照 ID、各表行数、尝试次数、ZIP 内文件名）在响应头
`X-Backup-Metadata`（JSON）和 `X-Snapshot-Id` 中。

### 模拟单表导出中途失败

故障在结果集第 4 行由数据库函数 `app_maybe_fail()` 抛错（真实的 COPY 中断）。
函数只认事务本地 GUC `app.fail_table`：置位即抛错、未置位直接放行；GUC 用
`SET LOCAL` 设置，事务回滚后自动失效，不影响其他会话和业务写入。
“第几次尝试注入”由 API 层按尝试序号控制：

| 请求体 | 行为 |
| --- | --- |
| `{"batch_no":"B2026-1101","fail_table":"work_orders"}` | 工单首次失败，**重试一次成功**（重试事务不再置位 GUC），返回 ZIP；检验记录不受影响只跑 1 次 |
| `{"batch_no":"B2026-1101","fail_table":"work_orders","fail_times":1}` | 同上（`fail_times` 默认 1） |
| `{"batch_no":"B2026-1101","fail_table":"inspection_records","fail_times":2}` | 检验记录首次和重试都置位 GUC、均失败 → **500，指出失败表，不返回任何备份** |

```bash
# 首次失败、重试成功
curl -sS -D - -o /tmp/ok.zip \
  -H 'Content-Type: application/json' \
  -d '{"batch_no":"B2026-1101","fail_table":"work_orders"}' \
  http://localhost:8000/api/v1/backups | grep -i x-backup-metadata

# 重试仍失败（HTTP 500，响应体说明失败的表）
curl -sS \
  -H 'Content-Type: application/json' \
  -d '{"batch_no":"B2026-1101","fail_table":"inspection_records","fail_times":2}' \
  http://localhost:8000/api/v1/backups
```

## 四、API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查（含数据库连通性） |
| GET | `/api/v1/batches` | 列出可导出批次及行数 |
| POST | `/api/v1/backups` | 导出 ZIP |
| POST | `/api/v1/batches/{batch_no}/freeze` | 按批次号冻结写入（201=新建，200=已冻结幂等返回） |
| DELETE | `/api/v1/batches/{batch_no}/freeze` | 解冻批次（未冻结返回 404） |
| GET | `/api/v1/batches/{batch_no}/freeze` | 查询单批次冻结状态（未冻结 404） |
| GET | `/api/v1/frozen-batches` | 列出所有冻结批次 |

### 批次冻结/解冻（事故批次只读）

运维排查产线故障时，可按批次号把该批次的工单与检验记录临时置为**只读**。
强制逻辑全部在数据库内（触发器 + 咨询锁 + 冻结登记表），应用直连或 psql
直接执行 SQL 同样生效，不依赖应用进程：

- **冻结范围按行判断**：两张表都以各行的 `batch_no` 判定；UPDATE 改批次号时
  原批次与新批次都必须可写，任一冻结即拒绝整行改动。
- **冻结等待在途写入**：冻结请求等待该批次在途写事务结束（默认超时
  `FREEZE_LOCK_TIMEOUT_MS=30000`，超时返回 **409** 且冻结不生效）；等待期间
  其他批次照常读写，目标批次的 ZIP 导出也不受影响（导出只读，不申请写锁）。
- **冻结前开启的事务也受限**：老快照事务（如 REPEATABLE READ）看不到新插入
  的冻结登记行，但触发器内的咨询锁申请与事务快照无关，照样立即失败。
- **冻结前未提交的改动不能在冻结期间提交**：提交时刻的延迟约束触发器会复检
  排队中的冻结请求并拒绝提交，事务整体回滚、不留残行。
- **TRUNCATE**：无法按行判断，存在任意冻结批次时语句级触发器一律拒绝。
- **重启保持**：冻结事实持久化在 `batch_write_freezes` 表（位于 docker
  volume `pgdata` 中）。API 重启时按表重建守护咨询锁；数据库重启导致守护
  连接掉线时，后台巡检线程（`FREEZE_WATCHDOG_INTERVAL_S`）自动重连重新持锁，
  巡检空窗期内登记表检查仍在拒绝写入。
- **解冻后**：删除登记行并释放守护锁，新事务立即可正常写入。

```bash
# 冻结（请求体可省略；reason 可选）
curl -s -X POST http://localhost:8000/api/v1/batches/B2026-1101/freeze \
  -H 'Content-Type: application/json' \
  -d '{"batch_no":"B2026-1101","reason":"incident-20261129"}'
# -> 201 {"batch_no":"B2026-1101","frozen":true,"reason":"...",
#         "frozen_by":"backup","frozen_at":"2026-..."}

# 冻结期间直连 SQL 写入会被数据库拒绝（SQLSTATE P0001）
# ERROR: BATCH_FROZEN: 批次 B2026-1101 已冻结，禁止对表 work_orders 执行 INSERT

# 冻结期间导出 ZIP 照常
curl -sS -OJ -H 'Content-Type: application/json' \
  -d '{"batch_no":"B2026-1101"}' http://localhost:8000/api/v1/backups

# 查看 / 解冻
curl -s http://localhost:8000/api/v1/frozen-batches
curl -s -X DELETE http://localhost:8000/api/v1/batches/B2026-1101/freeze
```

实现细节见 `db/init/04_batch_freeze.sql` 与 `app/freeze.py`。

### 备份请求体

`POST /api/v1/backups` 请求体：

| 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `batch_no` | string | 是 | 批次号 |
| `fail_table` | `work_orders` \| `inspection_records` | 否 | 模拟中途失败的表 |
| `fail_times` | 1 \| 2 | 否 | 每次尝试注入的失败次数（默认 1；2 表示重试也失败） |

成功返回 `application/zip`；批次不存在返回 404；重试后仍失败返回 500：

```json
{
  "detail": {
    "error": "export_failed",
    "batch_no": "B2026-1101",
    "failed_tables": ["inspection_records"],
    "attempts": 2,
    "message": "表 inspection_records 重试后仍导出失败，本次备份未生成任何文件；最后错误: ..."
  }
}
```

## 五、回导（恢复到同结构空表）

ZIP 内两份 CSV 已按外键依赖排序，先父后子：

```bash
docker compose exec api python /srv/scripts/restore.py \
  /path/to/backup_B2026-1101_xxx.zip \
  --dsn postgresql://backup:backup@db:5432/plant \
  --target-schema restore_b2026_1101
# 目标表非空时加 --truncate
```

脚本会在目标 schema 下创建与演练库同结构的空表，并依次 `COPY ... WITH (HEADER true)`。

## 六、端到端冒烟测试

```bash
docker compose exec api python /srv/tests/smoke_test.py
```

覆盖：正常导出与 ZIP 结构、单表失败重试成功、重试仍失败不返回残缺备份、
**导出期间并发写入仍读开始时快照**、CSV 回导空表的内容一致性、未知批次 404、
**批次冻结/解冻全链路（直连 SQL 拒绝、他批可写、冻结期仍可导出、解冻恢复）**。

## 七、设计说明与边界

- 备份为**按批次的局部逻辑备份**：仅含 `batch_no` 匹配的行，不是整库 dump。
- 快照隔离级别为 `REPEATABLE READ`；PostgreSQL 中 `pg_export_snapshot` 与
  `SET TRANSACTION SNAPSHOT` 要求同一数据库内的普通会话，本服务的连接池满足该条件。
- 单批次数据量在内存中缓冲后打包 ZIP，适合工单/检验记录这类批次级数据；
  超大批处理可在此基础上改为临时文件或流式 ZIP。
- 故障注入函数仅用于演练，靠 `SET LOCAL` 生效，正常请求（不带 `fail_table`）
  不会置位 GUC、函数直接放行，对生产写入零影响；重试是否注入由 API 按尝试
  序号控制，因此“重试一次成功”与“重试仍失败”两种演练都能稳定复现。
