# z-db

自研 Java 17 嵌入式关系型数据库（参考 H2 的内嵌形态），零运行时第三方依赖，支持进程内直接调用与 JDBC。

## 模块

| 模块 | 说明 |
| --- | --- |
| `z-db-core` | 核心引擎：SQL 解析/执行、表/索引/约束、事务、WAL + 快照持久化 |
| `z-db-jdbc` | JDBC 驱动：`jdbc:zdb:mem:<name>` 内存库、`jdbc:zdb:file:<dir>` 持久化库 |

## 特性

- **SQL 子集**：`CREATE TABLE [IF NOT EXISTS]`（类型、NOT NULL、DEFAULT、PRIMARY KEY、UNIQUE、AUTO_INCREMENT、表级主键/唯一约束）、`DROP TABLE [IF EXISTS]`、`CREATE [UNIQUE] INDEX [IF NOT EXISTS]`、`DROP INDEX [IF EXISTS]`、`INSERT`（单行/多行/指定列/DEFAULT/参数 `?`）、`UPDATE`、`DELETE`、`TRUNCATE [TABLE]`、`SELECT`（WHERE / ORDER BY / LIMIT / OFFSET / GROUP BY / HAVING / DISTINCT / 别名 / 聚合 / 标量函数 / `UNION [ALL]` / `[INNER|LEFT] JOIN ... ON` 与表别名）、`BEGIN`、`COMMIT`、`ROLLBACK`、`SAVEPOINT`、`ROLLBACK TO [SAVEPOINT]`、`RELEASE SAVEPOINT`、`CHECKPOINT`、`SHOW TABLES`、`SHOW METRICS`、`SHOW SLOW_QUERIES`、`DESCRIBE`。
- **类型**：`INT`、`BIGINT`、`DOUBLE`、`DECIMAL`、`VARCHAR(n)`、`BOOLEAN`、`TIMESTAMP`。
- **索引与约束**：主键/唯一约束（单列与联合）、普通/唯一二级索引、单列等值谓词自动走索引候选集。
- **事务与原子性**：显式事务（undo 日志支持回滚）、保存点（SAVEPOINT / ROLLBACK TO / RELEASE）、自动提交语句的 WAL 批量写入；多行 INSERT/UPDATE/DELETE 中途失败自动回滚本语句。
- **持久化与恢复**：`wal.log` 帧携带 LSN/时间戳与 CRC32，自动截断崩溃产生的半截/损坏尾帧；`snapshot.bin` 带检查点 LSN 与整文件 CRC，临时文件 + fsync + 原子改名写入；`CHECKPOINT` 合并快照并清空 WAL；恢复时跳过 LSN 不大于快照的旧 WAL 帧，保证检查点中断后幂等恢复。打开后可读取 `db.recoveryReport()` / SQL `SHOW RECOVERY` 获知重放帧数、跳过帧数、截断字节等恢复诊断。
- **备份 / 还原 / 时间点恢复**：`db.backup(dir)` 生成一致快照与带 SHA-256 校验的 `backup.meta`；`Database.restore(backupDir, targetDir)` 校验后还原；`Database.recoverToLsn(sourceDir, targetDir, lsn)` 与 `Database.recoverToTimestamp(sourceDir, targetDir, ts)` 支持按 LSN 或时间戳的时间点恢复；`db.verify()` 校验表行、索引映射及 WAL/快照文件并返回 `IntegrityReport`。
- **类 binlog**：`binlog.NNNNNN` 追加式事务日志（`BEGIN`/DDL/DML 行级前后镜像/`COMMIT`），仅记录已提交事务，支持轮转（`Database.open(dir, sync, maxBinlogFileBytes, maxBinlogFiles)`）、保留清理、`binlog.index`、按 `BinlogPosition` 位点读取、损坏尾帧截断、`db.binlog().readAllRecords()`、`SHOW BINLOG [LIMIT n]`，以及 `db.replayBinlog(sourceDir)` 离线重放到目标库。
- **自带观测**：`DbMetrics` 记录语句/查询/更新/错误计数、返回与影响行数、事务提交/回滚、检查点、WAL 字节、延迟总计/均值/最大、慢查询环形缓存（默认阈值 50ms，可用 `setSlowThresholdMillis` 调整）。可通过 `db.metricsSnapshot()`、`db.prometheusMetrics()`（`zdb_*` 指标）、SQL `SHOW METRICS` / `SHOW SLOW_QUERIES` 读取。
- **JDBC**：`DriverManager` 自动发现；支持 `Statement`、`PreparedStatement` 参数绑定、`ResultSet`、`DatabaseMetaData`、`setAutoCommit(false)` / `commit` / `rollback`。

## 快速开始

### Java API

```java
try (Database db = Database.open(Path.of("/data/zdb"));
     DatabaseConnection c = db.connection()) {
    c.execute("CREATE TABLE users (id INT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(32) NOT NULL UNIQUE, age INT)");
    c.update("INSERT INTO users (name, age) VALUES (?, ?)", "alice", 30);
    QueryResult r = c.query("SELECT id, name FROM users WHERE age >= ? ORDER BY name", 18);
    System.out.println(r.columns());   // [id, name]
    System.out.println(r.rows());

    c.begin();
    c.update("UPDATE users SET age = age + 1 WHERE name = 'alice'");
    c.rollback();

    c.checkpoint();
}
```

内存库：`Database.inMemory()`。

### JDBC

```java
try (Connection conn = DriverManager.getConnection("jdbc:zdb:file:/data/zdb")) {
    try (Statement st = conn.createStatement()) {
        st.executeUpdate("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(20))");
        st.executeUpdate("INSERT INTO t VALUES (1, 'a')");
    }
    try (PreparedStatement ps = conn.prepareStatement("SELECT v FROM t WHERE id = ?")) {
        ps.setInt(1, 1);
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) System.out.println(rs.getString(1));
        }
    }
}
```

持久化目录包含 `wal.log`、`snapshot.bin`、`binlog.NNNNNN` 与 `binlog.index`。每次提交在返回前写 WAL 与 binlog；`CHECKPOINT` 或 `DatabaseConnection.checkpoint()` 生成新快照并截断 WAL。

### 恢复与 binlog

```java
try (Database db = Database.open(Path.of("/data/zdb"))) {
    BackupInfo backup = db.backup(Path.of("/backup/zdb"));   // 一致备份 + SHA-256 校验
    IntegrityReport integrity = db.verify();                  // 表/索引/文件完整性
    RecoveryReport recovery = db.recoveryReport();            // 打开时的恢复诊断
    db.binlog().readAllRecords();                             // 读取 binlog 事件
}
try (Database restored = Database.restore(Path.of("/backup/zdb"), Path.of("/data/zdb-restored"))) { }
try (Database pitr = Database.recoverToLsn(Path.of("/data/zdb"), Path.of("/data/zdb-pitr"), 42L)) { }
try (Database replica = Database.open(Path.of("/data/zdb-replica"))) {
    replica.replayBinlog(Path.of("/data/zdb"));               // 重放 binlog 重建数据
}
```

### 观测

```java
db.metrics().setSlowThresholdMillis(20);       // 可调慢查询阈值
Map<String, Object> snap = db.metricsSnapshot();
String prom = db.prometheusMetrics();          // Prometheus 文本暴露
QueryResult slow = c.query("SHOW SLOW_QUERIES");
QueryResult allMetrics = c.query("SHOW METRICS");
```

## 边界

当前不包含：子查询、视图、ALTER TABLE、外键、触发器、多版本并发控制（内置串行化写锁与单活动事务）、网络服务协议。适合单机嵌入式/轻量数据场景。

## 构建与测试

```bash
mvn -o test
```

要求 JDK 17+（测试依赖 JUnit Jupiter 5.9.3，仅测试范围使用）。

## 文档目录

本项目文档统一收口在 `_doc/` 下（lead 002 规范八类固定编号表，桶按需存在）:

- [`_doc/001_arch/`](_doc/001_arch/) — 架构、接口、DB schema、协议、路线图
  - [`00-overview.md`](_doc/001_arch/00-overview.md) — 总体设计（架构切分、依赖方向与已知边界）
