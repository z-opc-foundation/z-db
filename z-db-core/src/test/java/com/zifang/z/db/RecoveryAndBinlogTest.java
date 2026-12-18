package com.zifang.z.db;

import com.zifang.z.db.storage.BinlogEvent;
import com.zifang.z.db.storage.BinlogManager;
import com.zifang.z.db.storage.BinlogPosition;
import com.zifang.z.db.storage.BinlogRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RecoveryAndBinlogTest {

    private static long lastLsn(Database db) {
        return ((Number) db.metricsSnapshot().get("last_lsn")).longValue();
    }

    @Test
    void recoveryReportAndStaleWalFramesSkipped(@TempDir Path dir) throws Exception {
        long lsnAfterCheckpoint;
        try (Database db = Database.open(dir); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(10))");
            c.update("INSERT INTO t VALUES (1, 'a')");
            byte[] walBeforeCheckpoint = Files.readAllBytes(dir.resolve("wal.log"));
            assertTrue(walBeforeCheckpoint.length > 0);
            c.checkpoint();
            lsnAfterCheckpoint = lastLsn(db);
            assertTrue(lsnAfterCheckpoint > 0);
            assertEquals(0L, Files.size(dir.resolve("wal.log")));
            // 模拟 checkpoint 写完快照后、截断 WAL 前崩溃：旧 WAL 帧仍在
            Files.write(dir.resolve("wal.log"), walBeforeCheckpoint, StandardOpenOption.APPEND);

            assertEquals(1, c.query("SELECT * FROM t").rowCount());
        }
        try (Database db = Database.open(dir); DatabaseConnection c = db.connection()) {
            RecoveryReport r = db.recoveryReport();
            assertTrue(r.loadedFromDisk);
            assertTrue(r.snapshotLoaded);
            assertEquals(lsnAfterCheckpoint, r.snapshotLsn);
            assertTrue(r.staleWalFramesSkipped >= 2, "旧 WAL 帧应被跳过而不是重复应用");
            assertEquals(0, r.walFramesReplayed);
            assertEquals(1, c.query("SELECT * FROM t").rowCount(), "旧帧不得重复插入");
            c.update("INSERT INTO t VALUES (2, 'b')");
            assertEquals(2, c.query("SELECT * FROM t").rowCount());
        }
        try (Database db = Database.open(dir); DatabaseConnection c = db.connection()) {
            assertEquals(2, c.query("SELECT * FROM t").rowCount());
            assertEquals(1, db.recoveryReport().walFramesReplayed);
            assertTrue(db.recoveryReport().clean());
            assertTrue(db.verify().ok(), db.verify().problems.toString());
        }
    }

    @Test
    void corruptedWalTailIsRepairedAndReported(@TempDir Path dir) throws Exception {
        try (Database db = Database.open(dir); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE t (id INT PRIMARY KEY)");
            c.update("INSERT INTO t VALUES (1), (2)");
        }
        Path wal = dir.resolve("wal.log");
        long goodSize = Files.size(wal);
        Files.write(wal, new byte[]{1, 2, 3, 4, 5, 6, 7}, StandardOpenOption.APPEND);

        try (Database db = Database.open(dir); DatabaseConnection c = db.connection()) {
            assertEquals(goodSize, Files.size(wal), "损坏尾帧被截断到最后一个完整帧");
            RecoveryReport r = db.recoveryReport();
            assertEquals(7L, r.walTruncatedBytes);
            assertTrue(r.walTailCorrupted);
            assertFalse(r.clean());
            assertEquals(2, c.query("SELECT * FROM t").rowCount());
        }

        // 在线校验发现尾部损坏
        try (Database db = Database.open(dir); DatabaseConnection c = db.connection()) {
            c.update("INSERT INTO t VALUES (3)");
            Files.write(wal, new byte[]{9, 9, 9}, StandardOpenOption.APPEND);
            IntegrityReport report = db.verify();
            assertFalse(report.ok());
            assertTrue(report.problems.stream().anyMatch(p -> p.contains("WAL")));
        }
    }

    @Test
    void backupRestoreAndBackupValidation(@TempDir Path dir) throws Exception {
        Path dataDir = dir.resolve("data");
        Path backupDir = dir.resolve("backup");
        Path restoredDir = dir.resolve("restored");
        BackupInfo info;
        try (Database db = Database.open(dataDir); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20) UNIQUE, age INT)");
            c.update("INSERT INTO users VALUES (1, 'alice', 30), (2, 'bob', 20)");
            c.execute("CREATE INDEX idx_age ON users (age)");
            c.update("UPDATE users SET age = 31 WHERE id = 1");
            info = db.backup(backupDir);
            assertEquals(1, info.tables);
            assertEquals(2, info.rows);
            assertEquals(64, info.sha256.length());
            assertEquals(info.lsn, db.metricsSnapshot().get("last_lsn"));
            assertTrue(Files.exists(backupDir.resolve("snapshot.bin")));
            assertTrue(Files.exists(backupDir.resolve("backup.meta")));
            assertThrows(ZDbException.class, () -> db.backup(dataDir), "不允许覆盖自身数据目录");

            // 备份后继续修改数据
            c.update("INSERT INTO users VALUES (3, 'carol', 40)");
            c.update("DELETE FROM users WHERE id = 2");
            c.execute("CREATE TABLE extra (id INT PRIMARY KEY)");
        }

        BackupInfo readInfo = Database.readBackupInfo(backupDir);
        assertEquals(info.lsn, readInfo.lsn);
        assertEquals(info.sha256, readInfo.sha256);

        try (Database restored = Database.restore(backupDir, restoredDir);
             DatabaseConnection c = restored.connection()) {
            QueryResult r = c.query("SELECT id, name, age FROM users ORDER BY id");
            assertEquals(2, r.rowCount());
            assertEquals("alice", r.get(0, "name"));
            assertEquals(31, ((Number) r.get(0, "age")).intValue());
            assertEquals("bob", r.get(1, "name"));
            assertThrows(ZDbException.class, () -> c.query("SELECT * FROM extra"));
            assertEquals(1, c.query("SELECT * FROM users WHERE age = 31").rowCount());
            assertTrue(restored.verify().ok());
        }

        // 篡改备份快照后校验失败，不破坏目标目录
        Path corruptBackup = dir.resolve("corrupt-backup");
        Files.createDirectories(corruptBackup);
        Files.copy(backupDir.resolve("backup.meta"), corruptBackup.resolve("backup.meta"));
        byte[] snap = Files.readAllBytes(backupDir.resolve("snapshot.bin"));
        snap[snap.length - 1] ^= 0x7F;
        Files.write(corruptBackup.resolve("snapshot.bin"), snap);
        assertThrows(ZDbException.class, () -> Database.readBackupInfo(corruptBackup));
        assertThrows(ZDbException.class, () -> Database.restore(corruptBackup, dir.resolve("bad-restore")));
    }

    @Test
    void pointInTimeRecoveryByLsnAndTimestamp(@TempDir Path dir) throws Exception {
        Path dataDir = dir.resolve("data");
        long lsnAfterCreate;
        long lsnAfterTwoRows;
        long tsBeforeUpdate;
        try (Database db = Database.open(dataDir); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(10))");
            lsnAfterCreate = lastLsn(db);
            c.update("INSERT INTO t VALUES (1, 'a')");
            c.update("INSERT INTO t VALUES (2, 'b')");
            lsnAfterTwoRows = lastLsn(db);
            tsBeforeUpdate = System.currentTimeMillis();
            Thread.sleep(15);
            c.update("UPDATE t SET v = 'changed' WHERE id = 1");
            c.update("INSERT INTO t VALUES (3, 'c')");
            assertTrue(lastLsn(db) > lsnAfterTwoRows);
        }

        try (Database rec = Database.recoverToLsn(dataDir, dir.resolve("target-lsn-create"), lsnAfterCreate);
             DatabaseConnection c = rec.connection()) {
            assertEquals(0, c.query("SELECT * FROM t").rowCount());
            assertTrue(rec.recoveryReport().snapshotLoaded);
            assertTrue(rec.verify().ok());
        }
        try (Database rec = Database.recoverToLsn(dataDir, dir.resolve("target-lsn-two"), lsnAfterTwoRows);
             DatabaseConnection c = rec.connection()) {
            QueryResult r = c.query("SELECT id, v FROM t ORDER BY id");
            assertEquals(2, r.rowCount());
            assertEquals("a", r.get(0, "v"));
            assertEquals("b", r.get(1, "v"));
            // 恢复结果落盘后可继续使用
            c.update("INSERT INTO t VALUES (9, 'z')");
        }
        try (Database reopened = Database.open(dir.resolve("target-lsn-two")); DatabaseConnection c = reopened.connection()) {
            assertEquals(3, c.query("SELECT * FROM t").rowCount());
        }

        try (Database rec = Database.recoverToTimestamp(dataDir, dir.resolve("target-ts"), tsBeforeUpdate);
             DatabaseConnection c = rec.connection()) {
            QueryResult r = c.query("SELECT id, v FROM t ORDER BY id");
            assertEquals(2, r.rowCount());
            assertEquals("a", r.get(0, "v"), "时间点恢复不应包含更新后的值");
            assertEquals("b", r.get(1, "v"));
        }
        assertThrows(ZDbException.class, () -> Database.recoverToLsn(dataDir, dataDir, 1L));
    }

    @Test
    void binlogCapturesDdlDmlTransactionsAndRollback(@TempDir Path dir) throws Exception {
        try (Database db = Database.open(dir); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR(20), qty INT)");
            c.update("INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20)");
            c.update("UPDATE t SET qty = 11 WHERE id = 1");
            c.update("DELETE FROM t WHERE id = 2");

            c.begin();
            c.update("INSERT INTO t VALUES (3, 'c', 30)");
            c.update("UPDATE t SET qty = 31 WHERE id = 3");
            c.commit();

            c.begin();
            c.update("INSERT INTO t VALUES (4, 'rolled', 40)");
            c.rollback();

            c.begin();
            c.update("INSERT INTO t VALUES (5, 'keep', 50)");
            c.execute("SAVEPOINT sp1");
            c.update("INSERT INTO t VALUES (6, 'discard', 60)");
            c.execute("ROLLBACK TO SAVEPOINT sp1");
            c.commit();

            List<BinlogRecord> records = db.binlog().readAllRecords();
            assertTrue(records.size() >= 12);
            long prevLsn = 0;
            for (BinlogRecord r : records) {
                assertTrue(r.event().lsn > prevLsn);
                prevLsn = r.event().lsn;
            }
            List<BinlogEvent> events = records.stream().map(BinlogRecord::event).toList();
            long createCount = events.stream().filter(e -> e.kind == BinlogEvent.Kind.CREATE_TABLE).count();
            assertEquals(1, createCount);
            long inserts = events.stream().filter(e -> e.kind == BinlogEvent.Kind.INSERT).count();
            assertEquals(4, inserts, "2 条自动提交 + 事务 3/5 插入，回滚与保存点撤销的插入不记录");
            assertTrue(events.stream().noneMatch(e -> e.after != null && Arrays.asList(e.after).contains("rolled")));
            assertTrue(events.stream().noneMatch(e -> e.after != null && Arrays.asList(e.after).contains("discard")));

            BinlogEvent update = events.stream().filter(e -> e.kind == BinlogEvent.Kind.UPDATE && e.rowId == 1)
                    .findFirst().orElseThrow();
            assertEquals(10, update.before[2]);
            assertEquals(11, update.after[2]);
            BinlogEvent delete = events.stream().filter(e -> e.kind == BinlogEvent.Kind.DELETE && e.rowId == 2)
                    .findFirst().orElseThrow();
            assertEquals("b", delete.before[1]);
            assertNull(delete.after);

            // 事务事件被 BEGIN/COMMIT 包裹且 txId 一致
            int beginIdx = -1;
            for (int i = 0; i < events.size(); i++) {
                if (events.get(i).kind == BinlogEvent.Kind.BEGIN
                        && i + 1 < events.size() && events.get(i + 1).rowId == 3) {
                    beginIdx = i;
                    break;
                }
            }
            assertTrue(beginIdx >= 0);
            long txId = events.get(beginIdx).txId;
            assertEquals(BinlogEvent.Kind.BEGIN, events.get(beginIdx).kind);
            for (int i = beginIdx; i < events.size(); i++) {
                assertEquals(txId, events.get(i).txId);
                if (i > beginIdx && events.get(i).kind == BinlogEvent.Kind.COMMIT) break;
            }

            // SQL 观测
            QueryResult shown = c.query("SHOW BINLOG");
            assertEquals(List.of("lsn", "file", "offset", "timestamp", "tx_id", "event_type", "table_name", "row_id"),
                    shown.columns());
            assertEquals(records.size(), shown.rowCount());
            QueryResult limited = c.query("SHOW BINLOG LIMIT 3");
            assertEquals(Math.min(3, records.size()), limited.rowCount());
            assertEquals(records.get(records.size() - 1).event().lsn, ((Number) limited.get(2, "lsn")).longValue());
            QueryResult recovery = c.query("SHOW RECOVERY");
            assertTrue(recovery.rowCount() >= 10);
        }
        assertTrue(Files.exists(dir.resolve("binlog.000001")));
        assertTrue(Files.exists(dir.resolve("binlog.index")));

        long maxLsnBefore;
        long lastTxId;
        try (Database db = Database.open(dir)) {
            List<BinlogRecord> before = db.binlog().readAllRecords();
            maxLsnBefore = before.get(before.size() - 1).event().lsn;
            lastTxId = db.binlog().lastPosition().lsn();
            try (DatabaseConnection c = db.connection()) {
                c.update("INSERT INTO t VALUES (7, 'after-reopen', 70)");
            }
            List<BinlogRecord> after = db.binlog().readAllRecords();
            assertTrue(after.size() > before.size());
            assertTrue(after.get(after.size() - 1).event().lsn > maxLsnBefore);
            assertTrue(after.get(after.size() - 1).event().txId > 0);
            assertNotNull(db.recoveryReport());
            assertTrue(lastTxId >= 0);
        }
    }

    @Test
    void binlogRotationRetentionPositionAndTornTail(@TempDir Path dir) throws Exception {
        long firstLsn;
        long lastLsn;
        try (Database db = Database.open(dir, false, 320, 3); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE t (id INT PRIMARY KEY)");
            for (int i = 1; i <= 40; i++) c.update("INSERT INTO t VALUES (?)", i);
            assertTrue(db.binlog().getFileCount() >= 2, "小阈值应触发 binlog 轮转");
            assertTrue(db.binlog().getFileCount() <= 3, "保留文件数应受 maxFiles 限制");
            List<String> files = db.binlog().listFiles();
            assertEquals(db.binlog().getFileCount(), files.size());
            for (String f : files) assertTrue(Files.exists(dir.resolve(f)), "索引中的文件应存在: " + f);
            assertFalse(Files.exists(dir.resolve("binlog.000001")), "最早的 binlog 文件应被清理");

            List<BinlogRecord> records = db.binlog().readAllRecords();
            assertFalse(records.isEmpty());
            firstLsn = records.get(0).event().lsn;
            lastLsn = records.get(records.size() - 1).event().lsn;
            assertTrue(firstLsn > 1, "清理旧文件后起始 LSN 应递增");
            for (int i = 1; i < records.size(); i++) {
                assertTrue(records.get(i).event().lsn > records.get(i - 1).event().lsn);
            }

            BinlogRecord mid = records.get(records.size() / 2);
            BinlogPosition pos = mid.position();
            List<BinlogRecord> tail = db.binlog().readFrom(pos);
            assertTrue(tail.size() >= records.size() - records.size() / 2);
            assertEquals(mid.event().lsn, tail.get(0).event().lsn);
            assertEquals(lastLsn, tail.get(tail.size() - 1).event().lsn);
            assertTrue(db.binlog().getEventCount() >= records.size());
        }

        // 模拟最后一个 binlog 文件尾部写入半截数据
        List<String> files = List.of(dir.toFile().list()).stream()
                .filter(n -> n.matches("binlog\\.\\d{6}")).sorted().toList();
        Path latest = dir.resolve(files.get(files.size() - 1));
        long goodSize = Files.size(latest);
        Files.write(latest, new byte[]{0x5A, 0x44, 0x42, 0x45, 0, 0, 0, 1, 9, 9}, StandardOpenOption.APPEND);

        try (Database db = Database.open(dir, false, 320, 3); DatabaseConnection c = db.connection()) {
            assertEquals(goodSize, Files.size(latest), "打开时应截断 binlog 损坏尾帧");
            assertTrue(db.recoveryReport().binlogTruncatedBytes >= 10);
            c.update("INSERT INTO t VALUES (41)");
            assertEquals(41, c.query("SELECT * FROM t").rowCount());
            long prev = 0;
            for (BinlogRecord r : db.binlog().readAllRecords()) {
                assertTrue(r.event().lsn > prev);
                prev = r.event().lsn;
            }
            assertTrue(prev > lastLsn);
        }
    }

    @Test
    void replayBinlogReconstructsDatabase(@TempDir Path dir) throws Exception {
        Path sourceDir = dir.resolve("source");
        try (Database source = Database.open(sourceDir); DatabaseConnection c = source.connection()) {
            c.execute("CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(20) UNIQUE, age INT)");
            c.execute("CREATE INDEX idx_name ON users (name)");
            c.update("INSERT INTO users VALUES (1, 'alice', 30), (2, 'bob', 20), (3, 'carol', 40)");
            c.update("UPDATE users SET age = age + 1 WHERE age >= 30");
            c.update("DELETE FROM users WHERE id = 2");
            c.execute("CREATE TABLE gone (id INT PRIMARY KEY)");
            c.update("INSERT INTO gone VALUES (1)");
            c.execute("DROP TABLE gone");
            c.begin();
            c.update("INSERT INTO users VALUES (4, 'dave', 50)");
            c.update("UPDATE users SET name = 'carol2' WHERE id = 3");
            c.commit();
            c.begin();
            c.update("INSERT INTO users VALUES (5, 'rolled', 0)");
            c.rollback();
        }
        // 生成一个回滚事务不写入 binlog 的源
        List<BinlogRecord> sourceRecords = BinlogManager.readDirectory(sourceDir);
        assertFalse(sourceRecords.isEmpty());

        Path targetDir = dir.resolve("target");
        try (Database target = Database.open(targetDir)) {
            int applied = target.replayBinlog(sourceDir);
            assertTrue(applied > 0);
            try (DatabaseConnection tc = target.connection()) {
                QueryResult r = tc.query("SELECT id, name, age FROM users ORDER BY id");
                assertEquals(3, r.rowCount());
                assertEquals("alice", r.get(0, "name"));
                assertEquals(31, ((Number) r.get(0, "age")).intValue());
                assertEquals("carol2", r.get(1, "name"));
                assertEquals("dave", r.get(2, "name"));
                assertThrows(ZDbException.class, () -> tc.query("SELECT * FROM gone"));
                assertEquals(1, tc.query("SELECT * FROM users WHERE name = 'carol2'").rowCount());
            }
            assertTrue(target.verify().ok(), target.verify().problems.toString());
            target.checkpoint();
        }
        try (Database reopened = Database.open(targetDir); DatabaseConnection c = reopened.connection()) {
            assertEquals(3, c.query("SELECT * FROM users").rowCount());
        }

        // 内存库也可重放 binlog
        try (Database mem = Database.inMemory(); DatabaseConnection c = mem.connection()) {
            assertTrue(mem.replayBinlog(sourceDir) > 0);
            assertEquals(3, c.query("SELECT * FROM users").rowCount());
        }
    }
}
