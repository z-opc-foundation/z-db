# 00 · 总体设计

> 口径截至 2026-12-24 `main`。README 的「特性 / 快速开始 / 恢复与 binlog / 观测 / 边界」是逐条细节的权威位置，本文只讲**架构切分、持久化与恢复**。

## 1. 这仓解决什么问题

自研 Java 17 嵌入式关系型数据库（参考 H2 内嵌形态），零运行时第三方依赖，支持进程内直接调用与 JDBC。

## 2. 模块与依赖方向

| 模块 | 说明 |
|---|---|
| `z-db-core` | 核心引擎：SQL 解析/执行、表/索引/约束、事务、WAL + 快照持久化、binlog、观测 |
| `z-db-jdbc` | JDBC 驱动：`jdbc:zdb:mem:<name>` 内存库、`jdbc:zdb:file:<dir>` 持久化库 |

## 3. 核心能力面

- **SQL 子集**：DDL（CREATE/DROP TABLE/INDEX）、DML（INSERT/UPDATE/DELETE/TRUNCATE）、SELECT（WHERE/ORDER BY/LIMIT/OFFSET/GROUP BY/HAVING/DISTINCT/聚合/标量函数/UNION/JOIN）、事务（BEGIN/COMMIT/ROLLBACK + SAVEPOINT）、CHECKPOINT、SHOW TABLES/METRICS/SLOW_QUERIES、DESCRIBE。
- **类型**：INT / BIGINT / DOUBLE / DECIMAL / VARCHAR(n) / BOOLEAN / TIMESTAMP。
- **索引与约束**：主键/唯一约束（单列与联合）、普通/唯一二级索引、单列等值谓词自动走索引候选集。
- **事务**：显式事务（undo 日志回滚）、保存点、自动提交的 WAL 批量写；多行 DML 中途失败自动回滚本语句。
- **持久化与恢复**：`wal.log` 帧带 LSN/时间戳/CRC32（自动截断半截尾帧）；`snapshot.bin` 带检查点 LSN 与整文件 CRC（临时文件 + fsync + 原子改名）；恢复跳过 ≤ 快照 LSN 的旧帧（幂等）；`db.recoveryReport()` / `SHOW RECOVERY` 看诊断。
- **备份/还原/PITR**：`db.backup(dir)`（一致快照 + SHA-256 `backup.meta`）、`Database.restore(backupDir, targetDir)`、`recoverToLsn` / `recoverToTimestamp`、`db.verify()` → `IntegrityReport`。
- **类 binlog**：`binlog.NNNNNN` 追加式事务日志（仅记已提交事务），轮转/清理/`binlog.index`/按位点读/`replayBinlog` 离线重放。
- **观测**：`DbMetrics`（语句/查询/错误/事务/检查点/WAL 字节/延迟/慢查询环形缓存），`prometheusMetrics()`（`zdb_*` 指标），`SHOW METRICS` / `SHOW SLOW_QUERIES`。

## 4. 已知边界

见 README「边界」节（单机嵌入式、非分布式；SQL 为子集）。备份口径另见 lead `006_部署方案/018_备份与恢复演练口径.md`。
