package com.zifang.z.db.jdbc;

import com.zifang.z.db.Database;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * JDBC 驱动。URL：
 * jdbc:zdb:mem:<name> 内存库；jdbc:zdb:file:<dir> 或 jdbc:zdb:<dir> 持久化库。
 */
public final class ZDbDriver implements Driver {
    private static final String PREFIX = "jdbc:zdb:";
    private static final Map<String, Holder> OPEN = new HashMap<>();

    private static final class Holder {
        final Database db;
        int refs;

        Holder(Database db) {
            this.db = db;
        }
    }

    static {
        try {
            DriverManager.registerDriver(new ZDbDriver());
        } catch (SQLException ignored) {
            // 注册失败时 DriverManager 仍可通过 SPI 加载
        }
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        if (url == null || !acceptsURL(url)) return null;
        try {
            Database db = acquire(url);
            return ZDbJdbc.newConnection(db, url);
        } catch (RuntimeException e) {
            throw new SQLException("打开数据库失败: " + e.getMessage(), e);
        }
    }

    private static synchronized Database acquire(String url) {
        Holder h = OPEN.get(url);
        if (h == null) {
            h = new Holder(openDatabase(url));
            OPEN.put(url, h);
        }
        h.refs++;
        return h.db;
    }

    private static Database openDatabase(String url) {
        String rest = url.substring(PREFIX.length());
        if (rest.startsWith("mem:")) return Database.inMemory();
        if (rest.startsWith("file:")) rest = rest.substring("file:".length());
        return Database.open(Path.of(rest));
    }

    static synchronized void release(String url, Database db) {
        Holder h = OPEN.get(url);
        if (h == null) {
            db.close();
            return;
        }
        h.refs--;
        if (h.refs <= 0) {
            OPEN.remove(url);
            h.db.close();
        }
    }

    @Override
    public boolean acceptsURL(String url) {
        return url != null && url.startsWith(PREFIX);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
        return new DriverPropertyInfo[0];
    }

    @Override
    public int getMajorVersion() {
        return 1;
    }

    @Override
    public int getMinorVersion() {
        return 0;
    }

    @Override
    public boolean jdbcCompliant() {
        return false;
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException();
    }

    static SQLException wrap(Throwable e) {
        if (e instanceof SQLException s) return s;
        return new SQLException(e.getMessage(), e);
    }
}
