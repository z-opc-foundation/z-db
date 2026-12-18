package com.zifang.z.db.storage;

import com.zifang.z.db.ZDbException;
import com.zifang.z.db.model.TableSchema;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;
import java.util.zip.CRC32;

/**
 * 类 binlog 的追加式事务日志：按事务写入 BEGIN/事件/COMMIT 帧，支持文件轮转、保留清理、
 * 位点读取、损坏尾帧截断以及离线重放。
 */
public final class BinlogManager implements AutoCloseable {
    public static final long DEFAULT_MAX_FILE_BYTES = 64L * 1024 * 1024;
    public static final int DEFAULT_MAX_FILES = 16;

    private static final int FILE_MAGIC = 0x5A444242; // ZDBB
    private static final int EVENT_MAGIC = 0x5A444245; // ZDBE
    private static final int VERSION = 1;
    private static final int FILE_HEADER = 8;
    private static final int EVENT_HEADER = 12;

    private final Path dir;
    private final boolean inMemory;
    private final boolean sync;
    private final long maxFileBytes;
    private final int maxFiles;
    private final List<Long> fileIndexes = new ArrayList<>();
    private final List<BinlogRecord> memoryRecords = new ArrayList<>();
    private long currentFileIndex = 1;
    private long currentOffset = FILE_HEADER;
    private long nextLsn = 1;
    private long nextTxId = 1;
    private long eventCount;
    private long recoveryTruncatedBytes;
    private long recoveryEvents;
    private int recoveryFiles;

    public BinlogManager(Path dir, boolean sync, long maxFileBytes, int maxFiles) {
        this.dir = dir;
        this.inMemory = dir == null;
        this.sync = sync;
        this.maxFileBytes = maxFileBytes <= 0 ? DEFAULT_MAX_FILE_BYTES : maxFileBytes;
        this.maxFiles = maxFiles <= 0 ? DEFAULT_MAX_FILES : maxFiles;
        if (!inMemory) {
            try {
                Files.createDirectories(dir);
                loadExisting();
                if (fileIndexes.isEmpty()) {
                    currentFileIndex = 1;
                    openNewFile(1);
                } else {
                    currentFileIndex = fileIndexes.get(fileIndexes.size() - 1);
                    Path current = path(currentFileIndex);
                    currentOffset = Files.size(current);
                }
                writeIndex();
            } catch (IOException e) {
                throw new ZDbException("初始化 binlog 失败: " + e.getMessage(), e);
            }
        }
    }

    public static String fileName(long fileIndex) {
        return String.format("binlog.%06d", fileIndex);
    }

    private Path path(long fileIndex) {
        return dir.resolve(fileName(fileIndex));
    }

    private void loadExisting() throws IOException {
        List<Path> found;
        try (Stream<Path> stream = Files.list(dir)) {
            found = stream.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().matches("binlog\\.\\d{6}"))
                    .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                    .toList();
        }
        for (Path file : found) {
            long fileIndex = Long.parseLong(file.getFileName().toString().substring("binlog.".length()));
            byte[] bytes = Files.readAllBytes(file);
            if (bytes.length < FILE_HEADER) {
                recoveryTruncatedBytes += bytes.length;
                openNewFile(fileIndex); // 覆写为合法文件头
                continue;
            }
            ByteBuffer hdr = ByteBuffer.wrap(bytes, 0, FILE_HEADER);
            int magic = hdr.getInt();
            int version = hdr.getInt();
            if (magic != FILE_MAGIC || version != VERSION) {
                throw new ZDbException("binlog 文件头损坏: " + file);
            }
            FileScan scan = scan(bytes, fileIndex);
            long size = bytes.length;
            if (scan.lastGood < size) {
                recoveryTruncatedBytes += size - scan.lastGood;
                try (FileChannel ch = FileChannel.open(file, StandardOpenOption.WRITE)) {
                    ch.truncate(scan.lastGood);
                    ch.force(true);
                }
            }
            for (BinlogRecord r : scan.records) {
                observe(r.event());
            }
            eventCount += scan.records.size();
            recoveryEvents += scan.records.size();
            recoveryFiles++;
            fileIndexes.add(fileIndex);
        }
    }

    private void observe(BinlogEvent e) {
        if (e.lsn >= nextLsn) nextLsn = e.lsn + 1;
        if (e.txId >= nextTxId) nextTxId = e.txId + 1;
    }

    private static final class FileScan {
        final List<BinlogRecord> records = new ArrayList<>();
        long lastGood = FILE_HEADER;
    }

    private static FileScan scan(byte[] bytes, long fileIndex) {
        FileScan result = new FileScan();
        int pos = FILE_HEADER;
        int n = bytes.length;
        while (pos + EVENT_HEADER <= n) {
            ByteBuffer buf = ByteBuffer.wrap(bytes, pos, n - pos);
            int magic = buf.getInt();
            int len = buf.getInt();
            int crc = buf.getInt();
            if (magic != EVENT_MAGIC || len < 0 || len > n - pos - EVENT_HEADER) break;
            byte[] payload = new byte[len];
            buf.get(payload);
            CRC32 c = new CRC32();
            c.update(payload);
            if ((int) c.getValue() != crc) break;
            BinlogEvent event;
            try {
                event = decode(payload);
            } catch (IOException | RuntimeException e) {
                break;
            }
            result.records.add(new BinlogRecord(fileIndex, fileName(fileIndex), pos, event));
            pos += EVENT_HEADER + len;
            result.lastGood = pos;
        }
        return result;
    }

    private void openNewFile(long fileIndex) throws IOException {
        Path file = path(fileIndex);
        ByteBuffer header = ByteBuffer.allocate(FILE_HEADER).putInt(FILE_MAGIC).putInt(VERSION);
        header.flip();
        try (FileChannel ch = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
            while (header.hasRemaining()) ch.write(header);
            if (sync) ch.force(true);
        }
        currentFileIndex = fileIndex;
        currentOffset = FILE_HEADER;
        if (!fileIndexes.contains(fileIndex)) fileIndexes.add(fileIndex);
        fileIndexes.sort(Long::compareTo);
        writeIndex();
    }

    private void writeIndex() {
        if (inMemory) return;
        StringBuilder sb = new StringBuilder();
        for (long idx : fileIndexes) sb.append(fileName(idx)).append('\n');
        try {
            Path index = dir.resolve("binlog.index");
            Path tmp = dir.resolve("binlog.index.tmp");
            Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8);
            Files.move(tmp, index, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException ignored) {
            // 索引文件仅用于巡检，失败不影响日志写入
        }
    }

    public List<BinlogRecord> append(long txId, List<BinlogEvent> events) {
        if (events == null || events.isEmpty()) return List.of();
        List<BinlogRecord> written = new ArrayList<>(events.size());
        for (BinlogEvent event : events) {
            written.add(appendOne(txId, event));
        }
        return written;
    }

    public BinlogRecord append(long txId, BinlogEvent event) {
        return appendOne(txId, event);
    }

    private BinlogRecord appendOne(long txId, BinlogEvent event) {
        event.lsn = nextLsn++;
        event.timestampMillis = System.currentTimeMillis();
        event.txId = txId;
        byte[] payload;
        try {
            payload = encode(event);
        } catch (IOException e) {
            throw new ZDbException("序列化 binlog 事件失败: " + e.getMessage(), e);
        }
        CRC32 crc = new CRC32();
        crc.update(payload);
        int frameLen = EVENT_HEADER + payload.length;
        if (inMemory) {
            long offset = currentOffset;
            currentOffset += frameLen;
            BinlogRecord rec = new BinlogRecord(currentFileIndex, fileName(currentFileIndex), offset, event);
            memoryRecords.add(rec);
            eventCount++;
            return rec;
        }
        try {
            if (currentOffset > FILE_HEADER && currentOffset + frameLen > maxFileBytes) {
                rotate();
            }
            long offset = currentOffset;
            ByteBuffer frame = ByteBuffer.allocate(frameLen);
            frame.putInt(EVENT_MAGIC).putInt(payload.length).putInt((int) crc.getValue()).put(payload);
            frame.flip();
            try (FileChannel ch = FileChannel.open(path(currentFileIndex), StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
                while (frame.hasRemaining()) ch.write(frame);
                if (sync) ch.force(true);
            }
            currentOffset += frameLen;
            eventCount++;
            return new BinlogRecord(currentFileIndex, fileName(currentFileIndex), offset, event);
        } catch (IOException e) {
            throw new ZDbException("写 binlog 失败: " + e.getMessage(), e);
        }
    }

    private void rotate() throws IOException {
        openNewFile(currentFileIndex + 1);
        enforceRetention();
    }

    private void enforceRetention() {
        while (fileIndexes.size() > maxFiles) {
            long oldest = fileIndexes.get(0);
            if (oldest == currentFileIndex) break;
            fileIndexes.remove(0);
            try {
                Files.deleteIfExists(path(oldest));
            } catch (IOException ignored) {
                // 删除旧日志失败时下次轮转继续尝试
            }
        }
        writeIndex();
    }

    public long nextTxId() {
        return nextTxId++;
    }

    public List<BinlogRecord> readAllRecords() {
        if (inMemory) return List.copyOf(memoryRecords);
        List<BinlogRecord> all = new ArrayList<>();
        for (long idx : new ArrayList<>(fileIndexes)) {
            all.addAll(readFileRecords(idx));
        }
        return all;
    }

    public List<BinlogRecord> readFrom(BinlogPosition position) {
        if (position == null) return readAllRecords();
        List<BinlogRecord> result = new ArrayList<>();
        for (BinlogRecord r : readAllRecords()) {
            if (r.fileIndex() > position.fileIndex()
                    || (r.fileIndex() == position.fileIndex() && r.offset() >= position.offset())) {
                result.add(r);
            }
        }
        return result;
    }

    private List<BinlogRecord> readFileRecords(long fileIndex) {
        try {
            Path file = path(fileIndex);
            if (!Files.exists(file)) return List.of();
            byte[] bytes = Files.readAllBytes(file);
            if (bytes.length < FILE_HEADER) return List.of();
            return scan(bytes, fileIndex).records;
        } catch (IOException e) {
            throw new ZDbException("读取 binlog 失败: " + e.getMessage(), e);
        }
    }

    public BinlogPosition lastPosition() {
        return new BinlogPosition(currentFileIndex, currentOffset, nextLsn - 1);
    }

    public long nextLsn() {
        return nextLsn;
    }

    public long getEventCount() {
        return eventCount;
    }

    public int getFileCount() {
        return inMemory ? 1 : fileIndexes.size();
    }

    public List<String> listFiles() {
        if (inMemory) return List.of(fileName(1));
        List<String> names = new ArrayList<>();
        for (long idx : fileIndexes) names.add(fileName(idx));
        return names;
    }

    public Path directory() {
        return dir;
    }

    public long getMaxFileBytes() {
        return maxFileBytes;
    }

    public int getMaxFiles() {
        return maxFiles;
    }

    public long recoveryTruncatedBytes() {
        return recoveryTruncatedBytes;
    }

    public long recoveryEvents() {
        return recoveryEvents;
    }

    public int recoveryFiles() {
        return recoveryFiles;
    }

    /**
     * 离线读取目录内的全部 binlog 事件（按文件序号顺序，忽略损坏尾帧）。
     */
    public static List<BinlogRecord> readDirectory(Path dir) {
        if (dir == null || !Files.isDirectory(dir)) return List.of();
        List<Path> files;
        try (Stream<Path> stream = Files.list(dir)) {
            files = stream.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().matches("binlog\\.\\d{6}"))
                    .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                    .toList();
        } catch (IOException e) {
            throw new ZDbException("读取 binlog 目录失败: " + e.getMessage(), e);
        }
        List<BinlogRecord> all = new ArrayList<>();
        for (Path file : files) {
            try {
                byte[] bytes = Files.readAllBytes(file);
                if (bytes.length < FILE_HEADER) continue;
                ByteBuffer hdr = ByteBuffer.wrap(bytes, 0, FILE_HEADER);
                if (hdr.getInt() != FILE_MAGIC || hdr.getInt() != VERSION) continue;
                long fileIndex = Long.parseLong(file.getFileName().toString().substring("binlog.".length()));
                all.addAll(scan(bytes, fileIndex).records);
            } catch (IOException ignored) {
                // 跳过不可读文件
            }
        }
        return all;
    }

    @Override
    public void close() {
        // 每次写入已完成持久化
    }

    private static byte[] encode(BinlogEvent event) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bos);
        out.writeLong(event.lsn);
        out.writeLong(event.timestampMillis);
        out.writeLong(event.txId);
        out.writeByte(event.kind.ordinal());
        switch (event.kind) {
            case BEGIN, COMMIT -> {
            }
            case CREATE_TABLE -> Storage.writeSchema(out, event.schema);
            case DROP_TABLE -> Storage.writeString(out, event.table);
            case CREATE_INDEX -> {
                Storage.writeString(out, event.table);
                Storage.writeString(out, event.indexName);
                out.writeBoolean(event.unique);
                out.writeInt(event.columns.size());
                for (String c : event.columns) Storage.writeString(out, c);
            }
            case DROP_INDEX -> {
                Storage.writeString(out, event.table);
                Storage.writeString(out, event.indexName);
            }
            case INSERT, UPDATE, DELETE -> {
                Storage.writeString(out, event.table);
                out.writeLong(event.rowId);
                Storage.writeValues(out, event.before);
                Storage.writeValues(out, event.after);
            }
        }
        out.flush();
        return bos.toByteArray();
    }

    private static BinlogEvent decode(byte[] payload) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        long lsn = in.readLong();
        long ts = in.readLong();
        long txId = in.readLong();
        int ord = in.readUnsignedByte();
        if (ord >= BinlogEvent.Kind.values().length) throw new IOException("未知 binlog 事件类型: " + ord);
        BinlogEvent.Kind kind = BinlogEvent.Kind.values()[ord];
        BinlogEvent event;
        switch (kind) {
            case BEGIN -> event = BinlogEvent.begin();
            case COMMIT -> event = BinlogEvent.commit();
            case CREATE_TABLE -> {
                TableSchema schema = Storage.readSchema(in);
                event = BinlogEvent.createTable(schema);
            }
            case DROP_TABLE -> event = BinlogEvent.dropTable(Storage.readString(in));
            case CREATE_INDEX -> {
                String table = Storage.readString(in);
                String idxName = Storage.readString(in);
                boolean unique = in.readBoolean();
                int n = in.readInt();
                List<String> cols = new ArrayList<>(n);
                for (int i = 0; i < n; i++) cols.add(Storage.readString(in));
                event = BinlogEvent.createIndex(table, idxName, cols, unique);
            }
            case DROP_INDEX -> {
                String table = Storage.readString(in);
                String idxName = Storage.readString(in);
                event = BinlogEvent.dropIndex(table, idxName);
            }
            case INSERT, UPDATE, DELETE -> {
                String table = Storage.readString(in);
                long rowId = in.readLong();
                Object[] before = Storage.readValues(in);
                Object[] after = Storage.readValues(in);
                event = switch (kind) {
                    case INSERT -> BinlogEvent.insert(table, rowId, after);
                    case UPDATE -> BinlogEvent.update(table, rowId, before, after);
                    default -> BinlogEvent.delete(table, rowId, before);
                };
            }
            default -> throw new IOException("未知 binlog 事件类型: " + kind);
        }
        event.lsn = lsn;
        event.timestampMillis = ts;
        event.txId = txId;
        return event;
    }
}
