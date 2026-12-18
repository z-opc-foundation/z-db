# z-db

自研 Java 17 嵌入式关系型数据库（参考 H2 的内嵌形态），零运行时第三方依赖，支持进程内直接调用与 JDBC。

## 模块

| 模块 | 说明 |
| --- | --- |
| `z-db-core` | 核心引擎：SQL 解析/执行、表/索引/约束、事务、WAL + 快照持久化 |
| `z-db-jdbc` | JDBC 驱动：`jdbc:zdb:mem:<name>` 内存库、`jdbc:zdb:file:<dir>` 持久化库 |

## 特性

- **SQL 子集**：`CREATE TABLE [IF NOT EXISTS]`（类型、NOT NULL、DEFAULT、PRIMARY KEY、UNIQUE、AUTO_INCREMENT、表级主键/唯一约束）、`DROP TABLE [IF EXISTS]`、`CREATE [UNIQUE] INDEX [IF NOT EXISTS]`、`DROP INDEX [IF EXISTS]`、`INSERT`（单行/多行/指定列/DEFAULT/参数 `?`）、`UPDATE`、`DELETE`、`SELECT`（WHERE / ORDER BY / LIMIT / OFFSET / GROUP BY / HAVING / DISTINCT / 别名 / 聚合 / 标量函数）、`BEGIN`、`COMMIT`、`ROLLBACK`、`CHECKPOINT`、`SHOW TABLES`、`DESCRIBE`。
- **类型**：`INT`、`BIGINT`、`DOUBLE`、`DECIMAL`、`VARCHAR(n)`、`BOOLEAN`、`TIMESTAMP`。
- **索引与约束**：主键/唯一约束（单列与联合）、普通/唯一二级索引、单列等值谓词自动走索引候选集。
- **事务与原子性**：显式事务（undo 日志支持回滚）、自动提交语句的 WAL 批量写入；多行 INSERT/UPDATE/DELETE 中途失败自动回滚本语句。
- **持久化**：`wal.log` 帧格式 `[magic][len][crc32][payload]`，自动截断崩溃产生的半截/损坏尾帧；`snapshot.bin` 通过临时文件 + fsync + 原子改名写入；`CHECKPOINT` 合并快照并清空 WAL。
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

持久化目录包含 `wal.log` 与 `snapshot.bin`。每次提交在返回前写 WAL；`CHECKPOINT` 或 `DatabaseConnection.checkpoint()` 生成新快照并截断 WAL。

## 边界

当前不包含：JOIN、子查询、视图、ALTER TABLE、外键、触发器、多版本并发控制（内置串行化写锁与单活动事务）、网络服务协议。适合单机嵌入式/轻量数据场景。

## 构建与测试

```bash
mvn -o test
```

要求 JDK 17+（测试依赖 JUnit Jupiter 5.9.3，仅测试范围使用）。
