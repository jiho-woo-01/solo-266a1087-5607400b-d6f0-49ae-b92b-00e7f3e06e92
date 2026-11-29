-- 02_fault_injection.sql：导出中途失败模拟
--
-- 原理：导出 SQL 的 WHERE 中（batch_no 过滤之后）调用 app_maybe_fail()。
-- 仅当事务本地 GUC app.fail_table 被置位时，函数在结果集第 4 行抛错，
-- 真实中断 COPY，模拟“导出中途失败”。
--
-- “第几次尝试注入失败”由 API 层决定：
--   * 只有处理被请求批次的工作连接会 SET LOCAL app.fail_table；
--   * SET LOCAL 随事务结束/回滚自动失效，不污染连接池中的连接，
--     也不影响正常业务写入；
--   * 重试事务不再置位 GUC 时，函数直接放行，重试即可成功。
CREATE OR REPLACE FUNCTION app_maybe_fail()
RETURNS BOOLEAN
LANGUAGE plpgsql
VOLATILE
PARALLEL UNSAFE
AS $$
DECLARE
    v_table TEXT := current_setting('app.fail_table', true);
BEGIN
    IF v_table IS NULL OR v_table = '' THEN
        RETURN TRUE;
    END IF;

    RAISE EXCEPTION 'SIMULATED_EXPORT_FAILURE: 表 % 导出中途失败',
        v_table
        USING ERRCODE = 'P0001';
END;
$$;

REVOKE ALL ON FUNCTION app_maybe_fail() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION app_maybe_fail() TO backup;
