package com.zifang.z.db.jdbc;

import com.zifang.z.db.Database;
import com.zifang.z.db.DatabaseConnection;
import com.zifang.z.db.OkResult;
import com.zifang.z.db.QueryResult;
import com.zifang.z.db.Result;
import com.zifang.z.db.UpdateResult;
import com.zifang.z.db.model.ColumnDef;
import com.zifang.z.db.model.DataType;
import com.zifang.z.db.model.Index;
import com.zifang.z.db.model.Table;
import com.zifang.z.db.model.TableSchema;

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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * 基于动态代理的轻量 JDBC 适配器，覆盖 Statement/PreparedStatement/ResultSet/MetaData 常用方法。
 */
final class ZDbJdbc {
    private static final String SCHEMA = "main";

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
                        return SCHEMA;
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
        ResultSet[] lastRs = {null};
        long[] lastUpdate = {-1L};
        return make(Statement.class, (proxy, method, args) -> {
            if (isObjectMethod(method)) return objectMethod(proxy, method, args, repr);
            try {
                switch (method.getName()) {
                    case "executeQuery": {
                        Result r = runSql(st, (String) args[0], null);
                        if (r instanceof QueryResult q) {
                            ResultSet rs = newResultSet(q);
                            lastRs[0] = rs;
                            lastUpdate[0] = -1L;
                            return rs;
                        }
                        throw new SQLException("该语句不返回结果集");
                    }
                    case "executeUpdate": {
                        Result r = runSql(st, (String) args[0], null);
                        int count = updateCount(r);
                        lastRs[0] = null;
                        lastUpdate[0] = count;
                        return count;
                    }
                    case "execute": {
                        Result r = runSql(st, (String) args[0], null);
                        if (r instanceof QueryResult q) {
                            lastRs[0] = newResultSet(q);
                            lastUpdate[0] = -1L;
                            return true;
                        }
                        lastRs[0] = null;
                        lastUpdate[0] = r instanceof UpdateResult u ? u.affected() : 0L;
                        return false;
                    }
                    case "getResultSet":
                        return lastRs[0];
                    case "getUpdateCount":
                        return (int) Math.min(Integer.MAX_VALUE, lastUpdate[0]);
                    case "getMoreResults":
                        lastRs[0] = null;
                        lastUpdate[0] = -1L;
                        return false;
                    case "close":
                        lastRs[0] = null;
                        lastUpdate[0] = -1L;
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
        ResultSet[] lastRs = {null};
        long[] lastUpdate = {-1L};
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
                        if (r instanceof QueryResult q) {
                            ResultSet rs = newResultSet(q);
                            lastRs[0] = rs;
                            lastUpdate[0] = -1L;
                            return rs;
                        }
                        throw new SQLException("该语句不返回结果集");
                    }
                    case "executeUpdate": {
                        Result r = runSql(st, sql, paramsArray(params));
                        int count = updateCount(r);
                        lastRs[0] = null;
                        lastUpdate[0] = count;
                        return count;
                    }
                    case "execute": {
                        Result r = runSql(st, sql, paramsArray(params));
                        if (r instanceof QueryResult q) {
                            lastRs[0] = newResultSet(q);
                            lastUpdate[0] = -1L;
                            return true;
                        }
                        lastRs[0] = null;
                        lastUpdate[0] = r instanceof UpdateResult u ? u.affected() : 0L;
                        return false;
                    }
                    case "getResultSet":
                        return lastRs[0];
                    case "getUpdateCount":
                        return (int) Math.min(Integer.MAX_VALUE, lastUpdate[0]);
                    case "getMoreResults":
                        lastRs[0] = null;
                        lastUpdate[0] = -1L;
                        return false;
                    case "close":
                        lastRs[0] = null;
                        lastUpdate[0] = -1L;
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
                case "getSearchStringEscape":
                    return "\\";
                case "getSQLKeywords":
                case "getNumericFunctions":
                case "getStringFunctions":
                case "getSystemFunctions":
                case "getTimeDateFunctions":
                    return "";
                case "isReadOnly":
                    return false;
                case "getSchemas":
                    return newResultSet(new QueryResult(
                            List.of("TABLE_SCHEM", "TABLE_CATALOG"),
                            List.of(List.of(SCHEMA, SCHEMA))));
                case "getCatalogs":
                    return newResultSet(new QueryResult(
                            List.of("TABLE_CAT"),
                            List.of(List.of(SCHEMA))));
                case "getTableTypes":
                    return newResultSet(new QueryResult(
                            List.of("TABLE_TYPE"),
                            List.of(List.of("TABLE"))));
                case "getTables":
                    return newResultSet(tablesResult(st.db, args));
                case "getColumns":
                    return newResultSet(columnsResult(st.db, args));
                case "getPrimaryKeys":
                    return newResultSet(primaryKeysResult(st.db, args));
                case "getIndexInfo":
                    return newResultSet(indexInfoResult(st.db, args));
                case "getImportedKeys":
                case "getExportedKeys":
                case "getCrossReference":
                    return newResultSet(new QueryResult(foreignKeyColumns(), List.of()));
                case "getProcedures":
                    return newResultSet(new QueryResult(
                            Arrays.asList("PROCEDURE_CAT", "PROCEDURE_SCHEM", "PROCEDURE_NAME",
                                    "RESERVED1", "RESERVED2", "RESERVED3", "REMARKS",
                                    "PROCEDURE_TYPE", "SPECIFIC_NAME"), List.of()));
                case "getProcedureColumns":
                    return newResultSet(new QueryResult(
                            Arrays.asList("PROCEDURE_CAT", "PROCEDURE_SCHEM", "PROCEDURE_NAME",
                                    "COLUMN_NAME", "COLUMN_TYPE", "DATA_TYPE", "TYPE_NAME",
                                    "PRECISION", "LENGTH", "SCALE", "RADIX", "NULLABLE", "REMARKS",
                                    "COLUMN_DEF", "SQL_DATA_TYPE", "SQL_DATETIME_SUB",
                                    "CHAR_OCTET_LENGTH", "ORDINAL_POSITION", "IS_NULLABLE",
                                    "SPECIFIC_NAME"), List.of()));
                case "getBestRowIdentifier":
                case "getVersionColumns":
                case "getTablePrivileges":
                case "getColumnPrivileges":
                case "getUDTs":
                case "getAttributes":
                case "getSuperTables":
                case "getSuperTypes":
                    return newResultSet(new QueryResult(List.of("COLUMN_NAME"), List.of()));
                case "getTypeInfo":
                    return newResultSet(typeInfoResult());
                case "supportsSchemasInTableDefinitions":
                case "supportsSchemasInDataManipulation":
                case "supportsCatalogsInTableDefinitions":
                case "supportsCatalogsInDataManipulation":
                    return true;
                case "supportsMixedCaseIdentifiers":
                case "supportsMixedCaseQuotedIdentifiers":
                    return false;
                case "storesLowerCaseIdentifiers":
                case "storesLowerCaseQuotedIdentifiers":
                    return true;
                case "getSQLStateType":
                    return DatabaseMetaData.sqlStateSQL;
                case "getResultSetHoldability":
                    return ResultSet.HOLD_CURSORS_OVER_COMMIT;
                default:
                    return defaultValue(method.getReturnType());
            }
        }, repr);
    }

    private static List<String> foreignKeyColumns() {
        return Arrays.asList("PKTABLE_CAT", "PKTABLE_SCHEM", "PKTABLE_NAME", "PKCOLUMN_NAME",
                "FKTABLE_CAT", "FKTABLE_SCHEM", "FKTABLE_NAME", "FKCOLUMN_NAME",
                "KEY_SEQ", "UPDATE_RULE", "DELETE_RULE", "FK_NAME", "PK_NAME", "DEFERRABILITY");
    }

    private static QueryResult tablesResult(Database db, Object[] args) {
        String catalog = arg(args, 0);
        String schemaPattern = arg(args, 1);
        String tablePattern = arg(args, 2);
        String[] types = args != null && args.length > 3 ? (String[]) args[3] : null;
        List<String> cols = Arrays.asList("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "TABLE_TYPE",
                "REMARKS", "TYPE_CAT", "TYPE_SCHEM", "TYPE_NAME", "SELF_REFERENCING_COL_NAME",
                "REF_GENERATION");
        List<List<Object>> rows = new ArrayList<>();
        if (!schemaAccepted(catalog, schemaPattern) || !typeAccepted(types, "TABLE")) {
            return new QueryResult(cols, rows);
        }
        synchronized (db) {
            for (String name : db.tableNames()) {
                if (!patternMatches(tablePattern, name)) continue;
                rows.add(Arrays.asList(SCHEMA, SCHEMA, name, "TABLE", "", null, null, null, null, null));
            }
        }
        return new QueryResult(cols, rows);
    }

    private static QueryResult columnsResult(Database db, Object[] args) {
        String catalog = arg(args, 0);
        String schemaPattern = arg(args, 1);
        String tablePattern = arg(args, 2);
        String columnPattern = arg(args, 3);
        List<String> cols = Arrays.asList("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME",
                "DATA_TYPE", "TYPE_NAME", "COLUMN_SIZE", "BUFFER_LENGTH", "DECIMAL_DIGITS",
                "NUM_PREC_RADIX", "NULLABLE", "REMARKS", "COLUMN_DEF", "SQL_DATA_TYPE",
                "SQL_DATETIME_SUB", "CHAR_OCTET_LENGTH", "ORDINAL_POSITION", "IS_NULLABLE",
                "SCOPE_CATALOG", "SCOPE_SCHEMA", "SCOPE_TABLE", "SOURCE_DATA_TYPE",
                "IS_AUTOINCREMENT", "IS_GENERATEDCOLUMN");
        List<List<Object>> rows = new ArrayList<>();
        if (!schemaAccepted(catalog, schemaPattern)) return new QueryResult(cols, rows);
        synchronized (db) {
            for (String name : db.tableNames()) {
                if (!patternMatches(tablePattern, name)) continue;
                Table table = db.findTable(name);
                if (table == null) continue;
                TableSchema schema = table.schema();
                List<ColumnDef> defs = schema.columns();
                for (int i = 0; i < defs.size(); i++) {
                    ColumnDef c = defs.get(i);
                    if (!patternMatches(columnPattern, c.name())) continue;
                    int size = columnSize(c);
                    int nullable = c.nullable() ? DatabaseMetaData.columnNullable : DatabaseMetaData.columnNoNulls;
                    Object def = defaultLiteral(c.defaultValue());
                    String typeName = c.type().name();
                    rows.add(Arrays.asList(SCHEMA, SCHEMA, schema.name(), c.name(),
                            sqlTypeOf(c.type()), typeName, size, null, decimalDigits(c), 10,
                            nullable, "", def, null, null, c.type() == DataType.VARCHAR ? size : null,
                            i + 1, c.nullable() ? "YES" : "NO", null, null, null, null,
                            c.autoIncrement() ? "YES" : "NO", "NO"));
                }
            }
        }
        return new QueryResult(cols, rows);
    }

    private static QueryResult primaryKeysResult(Database db, Object[] args) {
        String catalog = arg(args, 0);
        String schema = arg(args, 1);
        String tableName = arg(args, 2);
        List<String> cols = Arrays.asList("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME",
                "COLUMN_NAME", "KEY_SEQ", "PK_NAME");
        List<List<Object>> rows = new ArrayList<>();
        if (!schemaAccepted(catalog, schema)) return new QueryResult(cols, rows);
        synchronized (db) {
            Table table = db.findTable(tableName);
            if (table == null) return new QueryResult(cols, rows);
            TableSchema schemaDef = table.schema();
            int seq = 1;
            for (String pk : schemaDef.primaryKeyColumns()) {
                rows.add(Arrays.asList(SCHEMA, SCHEMA, schemaDef.name(), pk, seq++, "primary"));
            }
        }
        return new QueryResult(cols, rows);
    }

    private static QueryResult indexInfoResult(Database db, Object[] args) {
        String catalog = arg(args, 0);
        String schema = arg(args, 1);
        String tableName = arg(args, 2);
        boolean uniqueOnly = args != null && args.length > 3 && Boolean.TRUE.equals(args[3]);
        List<String> cols = Arrays.asList("TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME",
                "NON_UNIQUE", "INDEX_QUALIFIER", "INDEX_NAME", "TYPE", "ORDINAL_POSITION",
                "COLUMN_NAME", "ASC_OR_DESC", "CARDINALITY", "PAGES", "FILTER_CONDITION");
        List<List<Object>> rows = new ArrayList<>();
        if (!schemaAccepted(catalog, schema)) return new QueryResult(cols, rows);
        synchronized (db) {
            Table table = db.findTable(tableName);
            if (table == null) return new QueryResult(cols, rows);
            TableSchema schemaDef = table.schema();
            long rowCount = table.rowMap().size();
            for (Index idx : table.indexes()) {
                if (uniqueOnly && !idx.unique()) continue;
                int pos = 1;
                for (String colName : idx.columnNames()) {
                    rows.add(Arrays.asList(SCHEMA, SCHEMA, schemaDef.name(), !idx.unique(),
                            null, idx.name(), DatabaseMetaData.tableIndexOther, pos++,
                            colName, "A", rowCount, 0L, null));
                }
            }
        }
        return new QueryResult(cols, rows);
    }

    private static QueryResult typeInfoResult() {
        List<String> cols = Arrays.asList("TYPE_NAME", "DATA_TYPE", "PRECISION",
                "LITERAL_PREFIX", "LITERAL_SUFFIX", "CREATE_PARAMS", "NULLABLE",
                "CASE_SENSITIVE", "SEARCHABLE", "UNSIGNED_ATTRIBUTE", "FIXED_PREC_SCALE",
                "AUTO_INCREMENT", "LOCAL_TYPE_NAME", "MINIMUM_SCALE", "MAXIMUM_SCALE",
                "SQL_DATA_TYPE", "SQL_DATETIME_SUB", "NUM_PREC_RADIX");
        List<List<Object>> rows = new ArrayList<>();
        for (DataType type : DataType.values()) {
            int sqlType = sqlTypeOf(type);
            rows.add(Arrays.asList(type.name(), sqlType,
                    (Object) (type == DataType.VARCHAR ? 255 : 0), null, null, null,
                    DatabaseMetaData.typeNullable, true, DatabaseMetaData.typeSearchable,
                    false, false, type == DataType.INT || type == DataType.BIGINT,
                    type.name(), 0, 0, null, null, 10));
        }
        return new QueryResult(cols, rows);
    }

    private static String arg(Object[] args, int i) {
        return args != null && args.length > i && args[i] != null ? String.valueOf(args[i]) : null;
    }

    private static boolean schemaAccepted(String catalog, String schemaPattern) {
        if (catalog != null && !catalog.trim().isEmpty() && !SCHEMA.equalsIgnoreCase(catalog.trim())) {
            return false;
        }
        return schemaPattern == null || schemaPattern.trim().isEmpty()
                || SCHEMA.equalsIgnoreCase(schemaPattern.trim());
    }

    private static boolean typeAccepted(String[] types, String type) {
        if (types == null || types.length == 0) return true;
        for (String t : types) {
            if (t != null && type.equalsIgnoreCase(t.trim())) return true;
        }
        return false;
    }

    private static boolean patternMatches(String pattern, String value) {
        if (pattern == null || pattern.isEmpty()) return true;
        if (value == null) return false;
        if ("%".equals(pattern)) return true;
        StringBuilder regex = new StringBuilder();
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '\\' && i + 1 < pattern.length()) {
                regex.append(Pattern.quote(String.valueOf(pattern.charAt(++i))));
            } else if (c == '%') {
                regex.append(".*");
            } else if (c == '_') {
                regex.append('.');
            } else {
                regex.append(Pattern.quote(String.valueOf(c)));
            }
        }
        return Pattern.compile(regex.toString(), Pattern.CASE_INSENSITIVE | Pattern.DOTALL)
                .matcher(value).matches();
    }

    private static int sqlTypeOf(DataType type) {
        return switch (type) {
            case INT -> Types.INTEGER;
            case BIGINT -> Types.BIGINT;
            case DOUBLE -> Types.DOUBLE;
            case DECIMAL -> Types.DECIMAL;
            case VARCHAR -> Types.VARCHAR;
            case BOOLEAN -> Types.BOOLEAN;
            case TIMESTAMP -> Types.TIMESTAMP;
        };
    }

    private static int columnSize(ColumnDef c) {
        if (c.length() > 0) return c.length();
        return switch (c.type()) {
            case INT -> 11;
            case BIGINT -> 20;
            case DOUBLE -> 22;
            case DECIMAL -> 38;
            case VARCHAR -> 255;
            case BOOLEAN -> 1;
            case TIMESTAMP -> 26;
        };
    }

    private static int decimalDigits(ColumnDef c) {
        return c.type() == DataType.DECIMAL ? 0 : 0;
    }

    private static Object defaultLiteral(Object value) {
        if (value == null) return null;
        if (value instanceof String s) {
            return "'" + s.replace("'", "''") + "'";
        }
        return String.valueOf(value);
    }
}
