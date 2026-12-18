package com.zifang.z.db.jdbc;

import com.zifang.z.db.Database;
import com.zifang.z.db.DatabaseConnection;
import com.zifang.z.db.OkResult;
import com.zifang.z.db.QueryResult;
import com.zifang.z.db.Result;
import com.zifang.z.db.UpdateResult;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;

/**
 * 基于动态代理的轻量 JDBC 适配器，覆盖 Statement/PreparedStatement/ResultSet/MetaData 常用方法。
 */
final class ZDbJdbc {
    private ZDbJdbc() {
    }

    static final class ConnState {
        final Database db;
        final DatabaseConnection conn;
        final String url;
        Connection connectionProxy;
        boolean autoCommit = true;
        boolean closed;

        ConnState(Database db, String url) {
            this.db = db;
            this.conn = db.connection();
            this.url = url;
        }
    }

    static Connection newConnection(Database db, String url) {
        ConnState st = new ConnState(db, url);
        Connection proxy = make(Connection.class, connectionHandler(st), "ZDbConnection[" + url + "]");
        st.connectionProxy = proxy;
        return proxy;
    }

    private static Object objectMethod(Object proxy, Method m, Object[] args, String repr) {
        if (m.getDeclaringClass() != Object.class) return null;
        switch (m.getName()) {
            case "toString":
                return repr;
            case "hashCode":
                return System.identityHashCode(proxy);
            case "equals":
                return proxy == args[0];
            default:
                return null;
        }
    }

    private static boolean isObjectMethod(Method m) {
        return m.getDeclaringClass() == Object.class;
    }

    private static Object defaultValue(Class<?> rt) {
        if (!rt.isPrimitive()) return null;
        if (rt == boolean.class) return false;
        if (rt == char.class) return '\0';
        if (rt == long.class) return 0L;
        if (rt == double.class) return 0.0d;
        if (rt == float.class) return 0f;
        if (rt == short.class) return (short) 0;
        if (rt == byte.class) return (byte) 0;
        if (rt == void.class) return null;
        return 0;
    }

    @SuppressWarnings("unchecked")
    private static <T> T make(Class<T> iface, InvocationHandler handler, String repr) {
        return (T) Proxy.newProxyInstance(ZDbJdbc.class.getClassLoader(), new Class[]{iface}, handler);
    }

    private static InvocationHandler connectionHandler(ConnState st) {
        String repr = "ZDbConnection[" + st.url + "]";
        return (proxy, method, args) -> {
            if (isObjectMethod(method)) return objectMethod(proxy, method, args, repr);
            try {
                switch (method.getName()) {
                    case "close":
                        if (!st.closed) {
                            st.closed = true;
                            st.conn.close();
                            ZDbDriver.release(st.url, st.db);
                        }
                        return null;
                    case "isClosed":
                        return st.closed;
                    case "isValid":
                        return !st.closed;
                    case "createStatement":
                        return newStatement(st);
                    case "prepareStatement":
                        return newPreparedStatement(st, (String) args[0]);
                    case "getAutoCommit":
                        return st.autoCommit;
                    case "setAutoCommit": {
                        boolean ac = (Boolean) args[0];
                        if (st.closed) throw new SQLException("连接已关闭");
                        if (ac != st.autoCommit) {
                            if (st.conn.inTransaction()) {
                                if (ac) st.conn.commit();
                                else st.conn.rollback();
                            }
                            st.autoCommit = ac;
                        }
                        return null;
                    }
                    case "commit":
                        if (st.closed) throw new SQLException("连接已关闭");
                        if (st.autoCommit) throw new SQLException("autoCommit 模式下不能 commit");
                        if (st.conn.inTransaction()) st.conn.commit();
                        return null;
                    case "rollback":
                        if (st.closed) throw new SQLException("连接已关闭");
                        if (st.autoCommit) throw new SQLException("autoCommit 模式下不能 rollback");
                        if (st.conn.inTransaction()) st.conn.rollback();
                        return null;
                    case "getMetaData":
                        return databaseMetaData(st);
                    case "getCatalog":
                    case "getSchema":
                    case "getWarnings":
                        return null;
                    case "setReadOnly":
                    case "setTransactionIsolation":
                    case "setCatalog":
                    case "setSchema":
                    case "clearWarnings":
                    case "setHoldability":
                        return null;
                    case "getTransactionIsolation":
                        return Connection.TRANSACTION_SERIALIZABLE;
                    case "getHoldability":
                        return ResultSet.HOLD_CURSORS_OVER_COMMIT;
                    case "nativeSQL":
                        return args[0];
                    case "unwrap":
                        return ifaceCast(proxy, (Class<?>) args[0]);
                    case "isWrapperFor":
                        return ((Class<?>) args[0]).isInstance(proxy);
                    default:
                        return defaultValue(method.getReturnType());
                }
            } catch (SQLException e) {
                throw e;
            } catch (RuntimeException e) {
                throw ZDbDriver.wrap(e);
            }
        };
    }

    private static Object ifaceCast(Object proxy, Class<?> type) throws SQLException {
        if (type.isInstance(proxy)) return proxy;
        throw new SQLException("无法转换为 " + type.getName());
    }

    private static Result runSql(ConnState st, String sql, Object[] params) throws SQLException {
        if (st.closed) throw new SQLException("连接已关闭");
        try {
            if (!st.autoCommit && !st.conn.inTransaction()) st.conn.begin();
            return params == null ? st.conn.execute(sql) : st.conn.execute(sql, params);
        } catch (RuntimeException e) {
            throw ZDbDriver.wrap(e);
        }
    }

    private static int updateCount(Result r) throws SQLException {
        if (r instanceof UpdateResult u) return (int) Math.min(Integer.MAX_VALUE, u.affected());
        if (r instanceof OkResult) return 0;
        throw new SQLException("该语句返回结果集，不能使用 executeUpdate");
    }

    private static Statement newStatement(ConnState st) {
        String repr = "ZDbStatement";
        return make(Statement.class, (proxy, method, args) -> {
            if (isObjectMethod(method)) return objectMethod(proxy, method, args, repr);
            try {
                switch (method.getName()) {
                    case "executeQuery": {
                        Result r = runSql(st, (String) args[0], null);
                        if (r instanceof QueryResult q) return newResultSet(q);
                        throw new SQLException("该语句不返回结果集");
                    }
                    case "executeUpdate": {
                        Result r = runSql(st, (String) args[0], null);
                        return updateCount(r);
                    }
                    case "execute": {
                        Result r = runSql(st, (String) args[0], null);
                        return r instanceof QueryResult;
                    }
                    case "close":
                        return null;
                    case "isClosed":
                        return false;
                    case "getConnection":
                        return st.connectionProxy;
                    case "getFetchSize":
                    case "getMaxRows":
                        return 0;
                    default:
                        return defaultValue(method.getReturnType());
                }
            } catch (SQLException e) {
                throw e;
            } catch (RuntimeException e) {
                throw ZDbDriver.wrap(e);
            }
        }, repr);
    }

    private static PreparedStatement newPreparedStatement(ConnState st, String sql) {
        TreeMap<Integer, Object> params = new TreeMap<>();
        String repr = "ZDbPreparedStatement";
        return make(PreparedStatement.class, (proxy, method, args) -> {
            if (isObjectMethod(method)) return objectMethod(proxy, method, args, repr);
            String name = method.getName();
            try {
                if (name.startsWith("set") && name.length() > 3 && args != null && args.length >= 2
                        && args[0] instanceof Integer idx) {
                    if (name.equals("setNull")) {
                        params.put(idx, null);
                    } else if (name.equals("setTimestamp") && args[1] instanceof Timestamp ts) {
                        params.put(idx, ts.toLocalDateTime());
                    } else if (name.equals("setDate") && args[1] instanceof java.sql.Date d) {
                        params.put(idx, d.toLocalDate());
                    } else if (name.equals("setTime") && args[1] instanceof Time t) {
                        params.put(idx, t.toLocalTime());
                    } else if (name.equals("setObject") && args.length >= 3 && args[1] instanceof Timestamp ts) {
                        params.put(idx, ts.toLocalDateTime());
                    } else {
                        params.put(idx, args[1]);
                    }
                    return null;
                }
                switch (name) {
                    case "clearParameters":
                        params.clear();
                        return null;
                    case "executeQuery": {
                        Result r = runSql(st, sql, paramsArray(params));
                        if (r instanceof QueryResult q) return newResultSet(q);
                        throw new SQLException("该语句不返回结果集");
                    }
                    case "executeUpdate": {
                        Result r = runSql(st, sql, paramsArray(params));
                        return updateCount(r);
                    }
                    case "execute": {
                        Result r = runSql(st, sql, paramsArray(params));
                        return r instanceof QueryResult;
                    }
                    case "close":
                        return null;
                    case "isClosed":
                        return false;
                    case "getConnection":
                        return st.connectionProxy;
                    default:
                        return defaultValue(method.getReturnType());
                }
            } catch (SQLException e) {
                throw e;
            } catch (RuntimeException e) {
                throw ZDbDriver.wrap(e);
            }
        }, repr);
    }

    private static Object[] paramsArray(TreeMap<Integer, Object> params) {
        if (params.isEmpty()) return new Object[0];
        int max = params.lastKey();
        Object[] arr = new Object[Math.max(0, max)];
        for (int i = 1; i <= max; i++) arr[i - 1] = params.get(i);
        return arr;
    }

    private static ResultSet newResultSet(QueryResult qr) {
        int[] cursor = {-1};
        boolean[] closed = {false};
        boolean[] wasNull = {false};
        String repr = "ZDbResultSet";
        InvocationHandler h = (proxy, method, args) -> {
            if (isObjectMethod(method)) return objectMethod(proxy, method, args, repr);
            try {
                switch (method.getName()) {
                    case "next": {
                        if (closed[0]) throw new SQLException("ResultSet 已关闭");
                        cursor[0]++;
                        return cursor[0] < qr.rowCount();
                    }
                    case "close":
                        closed[0] = true;
                        return null;
                    case "isClosed":
                        return closed[0];
                    case "wasNull":
                        return wasNull[0];
                    case "getRow":
                        return cursor[0] < 0 ? 0 : cursor[0] + 1;
                    case "isBeforeFirst":
                        return cursor[0] < 0 && qr.rowCount() > 0;
                    case "isAfterLast":
                        return cursor[0] >= qr.rowCount() && qr.rowCount() > 0;
                    case "isFirst":
                        return cursor[0] == 0 && qr.rowCount() > 0;
                    case "isLast":
                        return cursor[0] == qr.rowCount() - 1 && qr.rowCount() > 0;
                    case "findColumn":
                        return findColumn(qr, (String) args[0]) + 1;
                    case "getMetaData":
                        return resultSetMetaData(qr);
                    case "getObject":
                    case "getInt":
                    case "getLong":
                    case "getShort":
                    case "getByte":
                    case "getDouble":
                    case "getFloat":
                    case "getBoolean":
                    case "getString":
                    case "getBigDecimal":
                    case "getTimestamp":
                    case "getDate":
                    case "getTime": {
                        if (args == null || args.length == 0) throw new SQLException("缺少列参数");
                        int col = args[0] instanceof Integer i ? i - 1 : findColumn(qr, (String) args[0]);
                        Object v = valueAt(qr, cursor[0], col);
                        wasNull[0] = v == null;
                        return convert(method.getName(), v);
                    }
                    default:
                        return defaultValue(method.getReturnType());
                }
            } catch (SQLException e) {
                throw e;
            } catch (RuntimeException e) {
                throw ZDbDriver.wrap(e);
            }
        };
        return make(ResultSet.class, h, repr);
    }

    private static Object valueAt(QueryResult qr, int cursor, int col) throws SQLException {
        if (cursor < 0 || cursor >= qr.rowCount()) throw new SQLException("ResultSet 未定位到有效行");
        if (col < 0 || col >= qr.columnCount()) throw new SQLException("列下标越界: " + (col + 1));
        return qr.get(cursor, col);
    }

    private static int findColumn(QueryResult qr, String label) throws SQLException {
        for (int i = 0; i < qr.columns().size(); i++) {
            if (qr.columns().get(i).equalsIgnoreCase(label)) return i;
        }
        throw new SQLException("列不存在: " + label);
    }

    private static Object convert(String getter, Object v) {
        boolean nullVal = v == null;
        switch (getter) {
            case "getInt":
                return nullVal ? 0 : (v instanceof Number n ? n.intValue() : Integer.parseInt(v.toString()));
            case "getLong":
                return nullVal ? 0L : (v instanceof Number n ? n.longValue() : Long.parseLong(v.toString()));
            case "getShort":
                return nullVal ? (short) 0 : (v instanceof Number n ? n.shortValue() : Short.parseShort(v.toString()));
            case "getByte":
                return nullVal ? (byte) 0 : (v instanceof Number n ? n.byteValue() : Byte.parseByte(v.toString()));
            case "getDouble":
                return nullVal ? 0.0 : (v instanceof Number n ? n.doubleValue() : Double.parseDouble(v.toString()));
            case "getFloat":
                return nullVal ? 0f : (v instanceof Number n ? n.floatValue() : Float.parseFloat(v.toString()));
            case "getBoolean":
                if (nullVal) return false;
                if (v instanceof Boolean b) return b;
                if (v instanceof Number n) return n.doubleValue() != 0;
                return Boolean.parseBoolean(v.toString());
            case "getBigDecimal":
                if (nullVal) return null;
                if (v instanceof BigDecimal bd) return bd;
                return new BigDecimal(v.toString());
            case "getString":
                return nullVal ? null : String.valueOf(v);
            case "getTimestamp":
                if (nullVal) return null;
                if (v instanceof Timestamp ts) return ts;
                if (v instanceof LocalDateTime ldt) return Timestamp.valueOf(ldt);
                return Timestamp.valueOf(v.toString());
            case "getDate":
                if (nullVal) return null;
                if (v instanceof LocalDateTime ldt) return java.sql.Date.valueOf(ldt.toLocalDate());
                if (v instanceof LocalDate ld) return java.sql.Date.valueOf(ld);
                return java.sql.Date.valueOf(v.toString());
            case "getTime":
                if (nullVal) return null;
                if (v instanceof LocalDateTime ldt) return Time.valueOf(ldt.toLocalTime());
                return Time.valueOf(v.toString());
            default:
                return v;
        }
    }

    private static ResultSetMetaData resultSetMetaData(QueryResult qr) {
        String repr = "ZDbResultSetMetaData";
        return make(ResultSetMetaData.class, (proxy, method, args) -> {
            if (isObjectMethod(method)) return objectMethod(proxy, method, args, repr);
            switch (method.getName()) {
                case "getColumnCount":
                    return qr.columnCount();
                case "getColumnLabel":
                case "getColumnName":
                    return qr.columns().get(((Integer) args[0]) - 1);
                case "getColumnType":
                    return sqlType(qr, ((Integer) args[0]) - 1);
                case "getColumnTypeName":
                    return typeName(sqlType(qr, ((Integer) args[0]) - 1));
                case "getColumnClassName":
                    return className(sqlType(qr, ((Integer) args[0]) - 1));
                case "isNullable":
                    return ResultSetMetaData.columnNullableUnknown;
                case "isAutoIncrement":
                case "isCaseSensitive":
                case "isCurrency":
                case "isDefinitelyWritable":
                case "isReadOnly":
                case "isSearchable":
                case "isSigned":
                case "isWritable":
                    return false;
                default:
                    return defaultValue(method.getReturnType());
            }
        }, repr);
    }

    private static int sqlType(QueryResult qr, int col) {
        for (List<Object> row : qr.rows()) {
            Object v = row.get(col);
            if (v != null) {
                if (v instanceof Integer) return Types.INTEGER;
                if (v instanceof Long) return Types.BIGINT;
                if (v instanceof Double || v instanceof Float) return Types.DOUBLE;
                if (v instanceof BigDecimal) return Types.DECIMAL;
                if (v instanceof Boolean) return Types.BOOLEAN;
                if (v instanceof LocalDateTime || v instanceof Timestamp) return Types.TIMESTAMP;
                return Types.VARCHAR;
            }
        }
        return Types.VARCHAR;
    }

    private static String typeName(int type) {
        return switch (type) {
            case Types.INTEGER -> "INT";
            case Types.BIGINT -> "BIGINT";
            case Types.DOUBLE -> "DOUBLE";
            case Types.DECIMAL -> "DECIMAL";
            case Types.BOOLEAN -> "BOOLEAN";
            case Types.TIMESTAMP -> "TIMESTAMP";
            default -> "VARCHAR";
        };
    }

    private static String className(int type) {
        return switch (type) {
            case Types.INTEGER -> Integer.class.getName();
            case Types.BIGINT -> Long.class.getName();
            case Types.DOUBLE -> Double.class.getName();
            case Types.DECIMAL -> BigDecimal.class.getName();
            case Types.BOOLEAN -> Boolean.class.getName();
            case Types.TIMESTAMP -> Timestamp.class.getName();
            default -> String.class.getName();
        };
    }

    private static DatabaseMetaData databaseMetaData(ConnState st) {
        String repr = "ZDbDatabaseMetaData";
        return make(DatabaseMetaData.class, (proxy, method, args) -> {
            if (isObjectMethod(method)) return objectMethod(proxy, method, args, repr);
            switch (method.getName()) {
                case "getDatabaseProductName":
                    return "z-db";
                case "getDatabaseProductVersion":
                    return "1.0.0";
                case "getDriverName":
                    return "z-db JDBC Driver";
                case "getDriverVersion":
                    return "1.0.0";
                case "getDriverMajorVersion":
                    return 1;
                case "getDriverMinorVersion":
                    return 0;
                case "getDatabaseMajorVersion":
                    return 1;
                case "getDatabaseMinorVersion":
                    return 0;
                case "getJDBCMajorVersion":
                    return 4;
                case "getJDBCMinorVersion":
                    return 2;
                case "getURL":
                    return st.url;
                case "getUserName":
                    return "";
                case "getConnection":
                    return st.connectionProxy;
                case "supportsTransactions":
                case "supportsTransactionIsolationLevel":
                case "supportsSelectForUpdate":
                    return true;
                case "getDefaultTransactionIsolation":
                    return Connection.TRANSACTION_SERIALIZABLE;
                case "getIdentifierQuoteString":
                    return "\"";
                case "getSQLKeywords":
                case "getNumericFunctions":
                case "getStringFunctions":
                case "getSystemFunctions":
                case "getTimeDateFunctions":
                    return "";
                case "isReadOnly":
                    return false;
                default:
                    return defaultValue(method.getReturnType());
            }
        }, repr);
    }
}
