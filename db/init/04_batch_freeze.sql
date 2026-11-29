-- 04_batch_freeze.sql：按批次号冻结/解冻写入
--
-- 强制层级（全部在数据库内完成，应用直连、psql 直连执行 SQL 都生效）：
--
-- 1. batch_write_freezes 登记表持久化冻结状态。行在表在，服务重启、
--    数据库重启后冻结状态不丢失；应用启动时按表中记录重建守护咨询锁。
--
-- 2. 每个批次号经 app_batch_lock_key() 映射为一个 bigint 咨询锁键：
--      * 业务写事务（INSERT/UPDATE/DELETE）在行级触发器中申请
--        “共享”事务级咨询锁 pg_try_advisory_xact_lock_shared：
--          - 同批次并发写入之间共享锁互不阻塞；
--          - 其他批次锁键不同，完全不受影响；
--          - 冻结期间该批次的排他咨询锁被守护连接持有，共享申请
--            立即失败并抛错，即使是冻结前开启的 REPEATABLE READ
--            老快照事务（看不到新插入的登记表行）也无法绕过。
--      * 冻结时应用的守护连接调用 pg_advisory_lock 申请“排他”
--        会话级咨询锁：与所有共享锁互斥，因此冻结请求会等待在途的
--        同批写入事务全部回滚（冻结排队期间提交会被延迟触发器拒绝）
--        后才完成；锁由守护连接持有到解冻。
--
-- 3. 触发器同时查询 batch_write_freezes（READ COMMITTED 下每条语句
--    看到最新已提交数据），作为咨询锁之外的第二道保险。
--
-- 4. 额外创建 DEFERRABLE INITIALLY DEFERRED 约束触发器，在事务提交
--    时刻再次校验：冻结前写入但尚未提交的改动，不能在冻结期间提交。
--
-- 5. UPDATE 改批次号时，原批次（OLD.batch_no）与新批次（NEW.batch_no）
--    都必须可写，任一冻结即拒绝整行改动。
--
-- 6. TRUNCATE 无法按行判断，语句级触发器在“存在任意冻结批次”时一律拒绝。

-- 冻结登记表：冻结状态的持久化事实来源
CREATE TABLE IF NOT EXISTS batch_write_freezes (
    batch_no   VARCHAR(40) PRIMARY KEY,
    reason     VARCHAR(200),
    frozen_by  VARCHAR(120) NOT NULL DEFAULT current_user,
    frozen_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

REVOKE ALL ON batch_write_freezes FROM PUBLIC;
GRANT SELECT, INSERT, DELETE ON batch_write_freezes TO backup;

-- 批次号 -> 咨询锁键（单 bigint 形式；固定扩展种子 8801 作为命名空间）
CREATE OR REPLACE FUNCTION app_batch_lock_key(p_batch_no TEXT)
RETURNS BIGINT
LANGUAGE sql
IMMUTABLE
AS $$
    SELECT hashtextextended(p_batch_no, 8801);
$$;

REVOKE ALL ON FUNCTION app_batch_lock_key(TEXT) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION app_batch_lock_key(TEXT) TO backup;

-- 行级写保护触发器函数：即时触发器与延迟约束触发器共用
CREATE OR REPLACE FUNCTION app_guard_batch_write()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_batch   TEXT;
    v_batches TEXT[];
    v_key     BIGINT;
    v_frozen  BOOLEAN;
BEGIN
    IF TG_OP = 'INSERT' THEN
        v_batches := ARRAY[NEW.batch_no];
    ELSIF TG_OP = 'DELETE' THEN
        v_batches := ARRAY[OLD.batch_no];
    ELSE
        -- UPDATE：改批次号时原批次与新批次都要可写
        IF NEW.batch_no IS NOT DISTINCT FROM OLD.batch_no THEN
            v_batches := ARRAY[NEW.batch_no];
        ELSE
            v_batches := ARRAY[OLD.batch_no, NEW.batch_no];
        END IF;
    END IF;

    FOREACH v_batch IN ARRAY v_batches LOOP
        v_key := app_batch_lock_key(v_batch);

        -- 第一道：咨询锁。冻结守护连接持有排他锁期间，共享申请立即失败，
        -- 不依赖本事务快照能否看到登记表的新行。
        IF NOT pg_try_advisory_xact_lock_shared(v_key) THEN
            RAISE EXCEPTION
                'BATCH_FROZEN: 批次 % 已冻结，禁止对表 % 执行 %',
                v_batch, TG_TABLE_NAME, TG_OP
                USING ERRCODE = 'P0001';
        END IF;

        -- 第二道：冻结登记表（READ COMMITTED 语句快照取最新已提交状态）
        SELECT EXISTS (
            SELECT 1 FROM batch_write_freezes WHERE batch_no = v_batch
        ) INTO v_frozen;
        IF v_frozen THEN
            RAISE EXCEPTION
                'BATCH_FROZEN: 批次 % 已冻结，禁止对表 % 执行 %',
                v_batch, TG_TABLE_NAME, TG_OP
                USING ERRCODE = 'P0001';
        END IF;

        -- 第三道：冻结请求可能正在排队（守护会话等待本事务等在途写入结束，
        -- 登记表行尚未插入）。提交时刻的延迟触发器据此拒绝“冻结前写入、
        -- 冻结期间提交”的改动。bigint 咨询锁在 pg_locks 中拆为
        -- classid(高32位)/objid(低32位)，objsubid=1。
        IF EXISTS (
            SELECT 1 FROM pg_locks
            WHERE locktype = 'advisory'
              AND NOT granted
              AND mode = 'ExclusiveLock'
              AND objsubid = 1
              AND classid = ((v_key >> 32) & 4294967295)::OID
              AND objid   = (v_key & 4294967295)::OID
        ) THEN
            RAISE EXCEPTION
                'BATCH_FROZEN: 批次 % 的冻结正在生效中，表 % 的 % 改动禁止提交',
                v_batch, TG_TABLE_NAME, TG_OP
                USING ERRCODE = 'P0001';
        END IF;
    END LOOP;

    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

REVOKE ALL ON FUNCTION app_guard_batch_write() FROM PUBLIC;

-- TRUNCATE 语句级保护：存在任意冻结批次即拒绝（TRUNCATE 无法按行判断）
CREATE OR REPLACE FUNCTION app_guard_batch_truncate()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM batch_write_freezes) THEN
        RAISE EXCEPTION
            'BATCH_FROZEN: 存在已冻结批次，禁止 TRUNCATE 表 %',
            TG_TABLE_NAME
            USING ERRCODE = 'P0001';
    END IF;
    RETURN NULL;
END;
$$;

REVOKE ALL ON FUNCTION app_guard_batch_truncate() FROM PUBLIC;

-- 幂等挂载触发器（CREATE TRIGGER 不支持 IF NOT EXISTS，用 DO 块保护，
-- 便于本脚本在已存在的库上重复执行）
DO $$
DECLARE
    v_tbl      REGCLASS;
    v_trg_name TEXT;
BEGIN
    FOREACH v_tbl IN ARRAY ARRAY[
        'public.work_orders'::REGCLASS,
        'public.inspection_records'::REGCLASS
    ] LOOP
        v_trg_name := replace(v_tbl::TEXT, '.', '_') || '_batch_guard';
        IF NOT EXISTS (
            SELECT 1 FROM pg_trigger
            WHERE tgrelid = v_tbl AND tgname = v_trg_name
        ) THEN
            EXECUTE format(
                'CREATE TRIGGER %I BEFORE INSERT OR UPDATE OR DELETE ON %s '
                'FOR EACH ROW EXECUTE FUNCTION app_guard_batch_write()',
                v_trg_name, v_tbl
            );
        END IF;

        v_trg_name := replace(v_tbl::TEXT, '.', '_') || '_batch_guard_deferred';
        IF NOT EXISTS (
            SELECT 1 FROM pg_trigger
            WHERE tgrelid = v_tbl AND tgname = v_trg_name
        ) THEN
            -- 提交时刻复检：冻结前已写入但未提交的改动不能在冻结期间提交
            EXECUTE format(
                'CREATE CONSTRAINT TRIGGER %I AFTER INSERT OR UPDATE OR DELETE '
                'ON %s DEFERRABLE INITIALLY DEFERRED FOR EACH ROW '
                'EXECUTE FUNCTION app_guard_batch_write()',
                v_trg_name, v_tbl
            );
        END IF;

        v_trg_name := replace(v_tbl::TEXT, '.', '_') || '_truncate_guard';
        IF NOT EXISTS (
            SELECT 1 FROM pg_trigger
            WHERE tgrelid = v_tbl AND tgname = v_trg_name
        ) THEN
            EXECUTE format(
                'CREATE TRIGGER %I BEFORE TRUNCATE ON %s '
                'FOR EACH STATEMENT EXECUTE FUNCTION app_guard_batch_truncate()',
                v_trg_name, v_tbl
            );
        END IF;
    END LOOP;
END;
$$;
