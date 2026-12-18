package com.zifang.z.db.storage;

import com.zifang.z.db.ZDbException;
import com.zifang.z.db.model.ColumnDef;
import com.zifang.z.db.model.DataType;
import com.zifang.z.db.model.TableSchema;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

/**
 * 持久化层：快照 snapshot.bin（临时文件 + fsync + 原子改名）+ WAL wal.log（帧级 CRC32、LSN、时间戳）。
 * 快照记录检查点 LSN，恢复时跳过 LSN 不大于快照的 WAL 帧，保证检查点中断后的幂等恢复。
 */
public final class Storage implements AutoCloseable {
    private static final int WAL_MAGIC_V1 = 0x5A444257; // ZDBW (旧格式, 12 字节头)
    private static final int WAL_MAGIC = 0x5A444232; // ZDB2 (新格式, 28 字节头: magic/len/crc/lsn/time)
    private static final int SNAP_MAGIC = 0x5A444253; // ZDBS
    private static final int VERSION = 2;
    private static final int WAL_HEADER_V1 = 12;
    private static final int WAL_HEADER = 28;

    public record SourceData(SnapshotData snapshot, WalLoadResult wal) {}

    public static final class SnapshotData {
        public final List<Op> ops;
        public final long lsn;
        public final long timestampMillis;
        public final boolean loaded;

        public SnapshotData(List<Op> ops, long lsn, long timestampMillis, boolean loaded) {
            this.ops = ops;
            this.lsn = lsn;
            this.timestampMillis = timestampMillis;
            this.loaded = loaded;
        }
    }

    public static final class WalRecord {
        public final long lsn;
        public final long timestampMillis;
        public final List<Op> ops;
        public final int frameBytes;

        public WalRecord(long lsn, long timestampMillis, List<Op> ops, int frameBytes) {
            this.lsn = lsn;
            this.timestampMillis = timestampMillis;
            this.ops = ops;
            this.frameBytes = frameBytes;
        }
    }

    public static final class WalLoadResult {
        public final List<WalRecord> records;
        public final int frames;
        public final int skippedFrames;
        public final long truncatedBytes;
        public final boolean corruptedTail;
        public final long lastLsn;
        public final long lastTimestampMillis;

        public WalLoadResult(List<WalRecord> records, int frames, int skippedFrames,
                             long truncatedBytes, boolean corruptedTail, long lastLsn, long lastTimestampMillis) {
            this.records = records;
            this.frames = frames;
            this.skippedFrames = skippedFrames;
            this.truncatedBytes = truncatedBytes;
            this.corruptedTail = corruptedTail;
            this.lastLsn = lastLsn;
            this.lastTimestampMillis = lastTimestampMillis;
        }
    }

    private final Path dir;
    private final Path walPath;
    private final Path snapshotPath;
    private final boolean inMemory;
    private final boolean sync;
    private long lastLsn;

    public Storage(Path dir, boolean inMemory, boolean sync) {
        this.dir = dir;
        this.inMemory = inMemory;
        this.sync = sync;
        this.walPath = dir == null ? null : dir.resolve("wal.log");
        this.snapshotPath = dir == null ? null : dir.resolve("snapshot.bin");
        if (!inMemory) {
            try {
                Files.createDirectories(dir);
                if (!Files.exists(walPath)) Files.createFile(walPath);
            } catch (IOException e) {
                throw new ZDbException("初始化存储失败: " + dir, e);
            }
        }
    }

    public Path directory() {
        return dir;
    }

    public Path walPath() {
        return walPath;
    }

    public Path snapshotPath() {
        return snapshotPath;
    }

    public long getLastLsn() {
        return lastLsn;
    }

    public void setLastLsn(long lsn) {
        if (lsn > lastLsn) lastLsn = lsn;
    }

    public SnapshotData loadSnapshot() {
        if (inMemory || !Files.exists(snapshotPath)) {
            return new SnapshotData(List.of(), 0L, 0L, false);
        }
        try {
            return parseSnapshot(Files.readAllBytes(snapshotPath));
        } catch (IOException e) {
            throw new ZDbException("读取快照失败: " + e.getMessage(), e);
        }
    }

    public static SnapshotData readSnapshotFile(Path snapshotPath) throws IOException {
        if (!Files.exists(snapshotPath)) return new SnapshotData(List.of(), 0L, 0L, false);
        return parseSnapshot(Files.readAllBytes(snapshotPath));
    }

    public static SnapshotData parseSnapshot(byte[] bytes) {
        if (bytes.length == 0) return new SnapshotData(List.of(), 0L, 0L, false);
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
            int magic = in.readInt();
            if (magic != SNAP_MAGIC) throw new ZDbException("快照文件魔数错误");
            int version = in.readInt();
            if (version == 1) {
                int count = in.readInt();
                List<Op> ops = new ArrayList<>(Math.max(0, count));
                for (int i = 0; i < count; i++) ops.add(readOp(in));
                return new SnapshotData(ops, 0L, 0L, true);
            }
            if (version != VERSION) throw new ZDbException("不支持的快照版本: " + version);
            if (bytes.length < 8 + 8 + 8 + 4 + 4) throw new ZDbException("快照文件不完整");
            int expectedCrc = ByteBuffer.wrap(bytes, bytes.length - 4, 4).getInt();
            CRC32 crc = new CRC32();
            crc.update(bytes, 0, bytes.length - 4);
            if ((int) crc.getValue() != expectedCrc) throw new ZDbException("快照文件校验失败");
            long lsn = in.readLong();
            long ts = in.readLong();
            int count = in.readInt();
            List<Op> ops = new ArrayList<>(Math.max(0, count));
            for (int i = 0; i < count; i++) ops.add(readOp(in));
            long consumed = bytes.length - in.available();
            if (consumed != bytes.length - 4) throw new ZDbException("快照文件尾随脏数据");
            return new SnapshotData(ops, lsn, ts, true);
        } catch (IOException e) {
            throw new ZDbException("读取快照失败: " + e.getMessage(), e);
        }
    }

    /**
     * 读取快照（v2 文件读取 lsn/时间戳；v1 返回 0）。
     */
    public static SnapshotData readSnapshotFileChecked(Path snapshotPath) throws IOException {
        if (!Files.exists(snapshotPath)) return new SnapshotData(List.of(), 0L, 0L, false);
        byte[] bytes = Files.readAllBytes(snapshotPath);
        if (bytes.length < 8) return parseSnapshot(bytes);
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
            int magic = in.readInt();
            if (magic != SNAP_MAGIC) throw new ZDbException("快照文件魔数错误");
            int version = in.readInt();
            if (version == 1) return parseSnapshot(bytes);
            if (version != VERSION) throw new ZDbException("不支持的快照版本: " + version);
            if (bytes.length < 8 + 8 + 8 + 4 + 4) throw new ZDbException("快照文件不完整");
            int expectedCrc = ByteBuffer.wrap(bytes, bytes.length - 4, 4).getInt();
            CRC32 crc = new CRC32();
            crc.update(bytes, 0, bytes.length - 4);
            if ((int) crc.getValue() != expectedCrc) throw new ZDbException("快照文件校验失败");
            long lsn = in.readLong();
            long ts = in.readLong();
            int count = in.readInt();
            List<Op> ops = new ArrayList<>(Math.max(0, count));
            for (int i = 0; i < count; i++) ops.add(readOp(in));
            long consumed = bytes.length - in.available();
            if (consumed != bytes.length - 4) throw new ZDbException("快照文件尾随脏数据");
            return new SnapshotData(ops, lsn, ts, true);
        } catch (RuntimeException e) {
            throw e;
        }
    }

    public WalLoadResult loadWal(long snapshotLsn) {
        return loadWal(snapshotLsn, true);
    }

    public WalLoadResult loadWal(long snapshotLsn, boolean repair) {
        if (inMemory || !Files.exists(walPath)) {
            return new WalLoadResult(List.of(), 0, 0, 0L, false, 0L, 0L);
        }
        try {
            byte[] all = Files.readAllBytes(walPath);
            List<WalRecord> records = new ArrayList<>();
            int pos = 0;
            int lastGood = 0;
            int frames = 0;
            int skipped = 0;
            long maxLsn = 0L;
            long lastTs = 0L;
            boolean corrupted = false;
            while (pos + 4 <= all.length) {
                ByteBuffer buf = ByteBuffer.wrap(all, pos, all.length - pos);
                int magic = buf.getInt();
                int header;
                int len;
                int crc;
                long lsn;
                long ts;
                if (magic == WAL_MAGIC) {
                    if (pos + WAL_HEADER > all.length) {
                        corrupted = true;
                        break;
                    }
                    header = WAL_HEADER;
                    len = buf.getInt();
                    crc = buf.getInt();
                    lsn = buf.getLong();
                    ts = buf.getLong();
                } else if (magic == WAL_MAGIC_V1) {
                    if (pos + WAL_HEADER_V1 > all.length) {
                        corrupted = true;
                        break;
                    }
                    header = WAL_HEADER_V1;
                    len = buf.getInt();
                    crc = buf.getInt();
                    lsn = 0L;
                    ts = 0L;
                } else {
                    corrupted = true;
                    break;
                }
                if (len < 0 || len > all.length - pos - header) {
                    corrupted = true;
                    break;
                }
                byte[] payload = new byte[len];
                buf.get(payload);
                CRC32 c = new CRC32();
                c.update(payload);
                if ((int) c.getValue() != crc) {
                    corrupted = true;
                    break;
                }
                List<Op> ops;
                try {
                    DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
                    int count = in.readInt();
                    ops = new ArrayList<>(Math.max(0, count));
                    for (int i = 0; i < count; i++) ops.add(readOp(in));
                } catch (IOException | RuntimeException e) {
                    corrupted = true;
                    break;
                }
                pos += header + len;
                lastGood = pos;
                frames++;
                if (lsn > maxLsn) maxLsn = lsn;
                if (ts > lastTs) lastTs = ts;
                if (lsn > 0 && lsn <= snapshotLsn) {
                    skipped++;
                    continue;
                }
                records.add(new WalRecord(lsn, ts, ops, header + len));
            }
            if (lastGood < all.length) corrupted = true;
            long truncated = all.length - lastGood;
            if (repair && truncated > 0) {
                // 崩溃可能留下半截/损坏尾帧，截断到最后一个完整帧
                try (FileChannel ch = FileChannel.open(walPath, StandardOpenOption.WRITE)) {
                    ch.truncate(lastGood);
                    ch.force(true);
                }
            }
            return new WalLoadResult(records, frames, skipped, truncated, corrupted, maxLsn, lastTs);
        } catch (IOException e) {
            throw new ZDbException("读取 WAL 失败: " + e.getMessage(), e);
        }
    }

    public WalRecord appendBatch(List<Op> ops, long timestampMillis) {
        if (inMemory || ops == null || ops.isEmpty()) return null;
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bos);
            out.writeInt(ops.size());
            for (Op op : ops) writeOp(out, op);
            out.flush();
            byte[] payload = bos.toByteArray();
            CRC32 crc = new CRC32();
            crc.update(payload);
            long lsn = ++lastLsn;
            ByteBuffer frame = ByteBuffer.allocate(WAL_HEADER + payload.length);
            frame.putInt(WAL_MAGIC).putInt(payload.length).putInt((int) crc.getValue())
                    .putLong(lsn).putLong(timestampMillis).put(payload);
            frame.flip();
            try (FileChannel ch = FileChannel.open(walPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
                while (frame.hasRemaining()) ch.write(frame);
                if (sync) ch.force(true);
            }
            return new WalRecord(lsn, timestampMillis, List.copyOf(ops), frame.limit());
        } catch (IOException e) {
            throw new ZDbException("写 WAL 失败: " + e.getMessage(), e);
        }
    }

    public void writeSnapshot(List<Op> ops, long lsn, long timestampMillis) {
        if (inMemory) return;
        try {
            writeSnapshotFile(snapshotPath, ops, lsn, timestampMillis, sync);
            try (FileChannel ch = FileChannel.open(walPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                if (sync) ch.force(true);
            }
        } catch (IOException e) {
            throw new ZDbException("写快照失败: " + e.getMessage(), e);
        }
    }

    public static void writeSnapshotFile(Path file, List<Op> ops, long lsn, long timestampMillis, boolean sync) {
        if (file.getParent() != null) {
            try {
                Files.createDirectories(file.getParent());
            } catch (IOException e) {
                throw new ZDbException("创建快照目录失败: " + file.getParent(), e);
            }
        }
        Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bos);
            out.writeInt(SNAP_MAGIC);
            out.writeInt(VERSION);
            out.writeLong(lsn);
            out.writeLong(timestampMillis);
            out.writeInt(ops.size());
            for (Op op : ops) writeOp(out, op);
            out.flush();
            byte[] body = bos.toByteArray();
            CRC32 crc = new CRC32();
            crc.update(body);
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buf = ByteBuffer.wrap(body);
                while (buf.hasRemaining()) ch.write(buf);
                ByteBuffer tail = ByteBuffer.allocate(4).putInt((int) crc.getValue()).flip();
                while (tail.hasRemaining()) ch.write(tail);
                if (sync) ch.force(true);
            }
            try {
                Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (java.nio.file.AtomicMoveNotSupportedException e) {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
            }
            if (sync) {
                try (FileChannel dir = FileChannel.open(file.getParent() == null ? Path.of(".") : file.getParent(), StandardOpenOption.READ)) {
                    dir.force(true);
                } catch (IOException ignored) {
                    // 部分平台不支持目录 fsync
                }
            }
        } catch (IOException e) {
            throw new ZDbException("写快照失败: " + e.getMessage(), e);
        }
    }

    @Override
    public void close() {
        // 每次写都带 fsync，无需额外动作
    }

    static void writeOp(DataOutputStream out, Op op) throws IOException {
        out.writeByte(op.kind.ordinal());
        switch (op.kind) {
            case CREATE_TABLE -> writeSchema(out, op.schema);
            case DROP_TABLE -> writeString(out, op.table);
            case CREATE_INDEX -> {
                writeString(out, op.table);
                writeString(out, op.indexName);
                out.writeBoolean(op.unique);
                out.writeInt(op.columns.size());
                for (String c : op.columns) writeString(out, c);
            }
            case DROP_INDEX -> {
                writeString(out, op.table);
                writeString(out, op.indexName);
            }
            case INSERT, UPDATE -> {
                writeString(out, op.table);
                out.writeLong(op.rowId);
                writeValues(out, op.values);
            }
            case DELETE -> {
                writeString(out, op.table);
                out.writeLong(op.rowId);
            }
        }
    }

    static Op readOp(DataInputStream in) throws IOException {
        int ord = in.readUnsignedByte();
        if (ord >= Op.Kind.values().length) throw new IOException("未知操作类型: " + ord);
        Op.Kind kind = Op.Kind.values()[ord];
        return switch (kind) {
            case CREATE_TABLE -> Op.createTable(readSchema(in));
            case DROP_TABLE -> Op.dropTable(readString(in));
            case CREATE_INDEX -> {
                String table = readString(in);
                String name = readString(in);
                boolean unique = in.readBoolean();
                int n = in.readInt();
                List<String> cols = new ArrayList<>();
                for (int i = 0; i < n; i++) cols.add(readString(in));
                yield Op.createIndex(table, name, cols, unique);
            }
            case DROP_INDEX -> Op.dropIndex(readString(in), readString(in));
            case INSERT -> Op.insert(readString(in), in.readLong(), readValues(in));
            case UPDATE -> Op.update(readString(in), in.readLong(), readValues(in));
            case DELETE -> Op.delete(readString(in), in.readLong());
        };
    }

    static void writeValues(DataOutputStream out, Object[] values) throws IOException {
        if (values == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(values.length);
        for (Object v : values) writeValue(out, v);
    }

    static Object[] readValues(DataInputStream in) throws IOException {
        int n = in.readInt();
        if (n < 0) return null;
        Object[] values = new Object[n];
        for (int i = 0; i < n; i++) values[i] = readValue(in);
        return values;
    }

    static void writeSchema(DataOutputStream out, TableSchema schema) throws IOException {
        writeString(out, schema.name());
        out.writeInt(schema.columnCount());
        for (ColumnDef c : schema.columns()) {
            writeString(out, c.name());
            out.writeByte(c.type().ordinal());
            out.writeInt(c.length());
            out.writeBoolean(c.nullable());
            out.writeBoolean(c.primaryKey());
            out.writeBoolean(c.unique());
            out.writeBoolean(c.autoIncrement());
            if (c.defaultValue() == null) {
                out.writeBoolean(false);
            } else {
                out.writeBoolean(true);
                writeValue(out, c.defaultValue());
            }
        }
    }

    static TableSchema readSchema(DataInputStream in) throws IOException {
        String name = readString(in);
        int n = in.readInt();
        List<ColumnDef> cols = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            String cname = readString(in);
            DataType type = DataType.values()[in.readUnsignedByte()];
            int length = in.readInt();
            boolean nullable = in.readBoolean();
            boolean pk = in.readBoolean();
            boolean unique = in.readBoolean();
            boolean auto = in.readBoolean();
            Object def = in.readBoolean() ? readValue(in) : null;
            cols.add(new ColumnDef(cname, type, length, nullable, pk, unique, auto, def));
        }
        return new TableSchema(name, cols);
    }

    static void writeString(DataOutputStream out, String s) throws IOException {
        if (s == null) {
            out.writeInt(-1);
            return;
        }
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    static String readString(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len < 0) return null;
        if (len > 64 * 1024 * 1024) throw new IOException("字符串过长: " + len);
        byte[] b = new byte[len];
        in.readFully(b);
        return new String(b, StandardCharsets.UTF_8);
    }

    static void writeValue(DataOutputStream out, Object v) throws IOException {
        if (v == null) {
            out.writeByte(0);
        } else if (v instanceof Integer i) {
            out.writeByte(1);
            out.writeInt(i);
        } else if (v instanceof Long l) {
            out.writeByte(2);
            out.writeLong(l);
        } else if (v instanceof Double d) {
            out.writeByte(3);
            out.writeDouble(d);
        } else if (v instanceof BigDecimal bd) {
            out.writeByte(4);
            writeString(out, bd.toPlainString());
        } else if (v instanceof String s) {
            out.writeByte(5);
            writeString(out, s);
        } else if (v instanceof Boolean b) {
            out.writeByte(6);
            out.writeBoolean(b);
        } else if (v instanceof LocalDateTime ts) {
            out.writeByte(7);
            writeString(out, ts.toString());
        } else {
            throw new IOException("不支持的存储值类型: " + v.getClass());
        }
    }

    static Object readValue(DataInputStream in) throws IOException {
        int tag = in.readUnsignedByte();
        return switch (tag) {
            case 0 -> null;
            case 1 -> in.readInt();
            case 2 -> in.readLong();
            case 3 -> in.readDouble();
            case 4 -> new BigDecimal(readString(in));
            case 5 -> readString(in);
            case 6 -> in.readBoolean();
            case 7 -> LocalDateTime.parse(readString(in));
            default -> throw new IOException("未知值类型: " + tag);
        };
    }
}
