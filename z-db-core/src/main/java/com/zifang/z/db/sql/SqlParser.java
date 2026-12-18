package com.zifang.z.db.sql;

import com.zifang.z.db.ZDbException;
import com.zifang.z.db.model.DataType;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * 轻量 SQL 词法/语法解析器。支持 DDL/DML/查询/聚合/排序/分页/事务语句。
 */
public final class SqlParser {

    // ---------- AST ----------
    public interface Stmt {}

    public record BeginStmt() implements Stmt {}
    public record CommitStmt() implements Stmt {}
    public record RollbackStmt() implements Stmt {}
    public record CheckpointStmt() implements Stmt {}
    public record ShowBinlogStmt(Long limit) implements Stmt {}
    public record ShowRecoveryStmt() implements Stmt {}
    public record ShowTablesStmt() implements Stmt {}
    public record ShowMetricsStmt() implements Stmt {}
    public record ShowSlowQueriesStmt() implements Stmt {}
    public record DescribeStmt(String table) implements Stmt {}
    public record SavepointStmt(String name) implements Stmt {}
    public record RollbackToStmt(String name) implements Stmt {}
    public record ReleaseSavepointStmt(String name) implements Stmt {}
    public record TruncateStmt(String table) implements Stmt {}
    public record UnionStmt(List<SelectStmt> parts, List<Boolean> allFlags) implements Stmt {}

    public record ColumnSpec(String name, DataType type, int length, boolean nullable,
                             boolean primaryKey, boolean unique, boolean autoIncrement, Expr defaultExpr) {}

    public record UniqueKey(List<String> columns) {}

    public record CreateTableStmt(String name, boolean ifNotExists, List<ColumnSpec> columns,
                                  List<String> primaryKey, List<UniqueKey> uniqueKeys) implements Stmt {}

    public record DropTableStmt(String name, boolean ifExists) implements Stmt {}

    public record CreateIndexStmt(String indexName, String table, boolean unique,
                                  boolean ifNotExists, List<String> columns) implements Stmt {}

    public record DropIndexStmt(String indexName, String table, boolean ifExists) implements Stmt {}

    public record InsertStmt(String table, List<String> columns, List<List<Expr>> rows) implements Stmt {}

    public record Assignment(String column, Expr value) {}

    public record UpdateStmt(String table, List<Assignment> assignments, Expr where) implements Stmt {}

    public record DeleteStmt(String table, Expr where) implements Stmt {}

    public record SelectItem(Expr expr, String alias, boolean star, String starTable) {}

    public record OrderItem(Expr expr, boolean desc) {}

    public record Join(String table, String alias, boolean left, Expr on) {}

    public record SelectStmt(List<SelectItem> items, boolean distinct, String table, String alias,
                             List<Join> joins, Expr where, List<Expr> groupBy, Expr having,
                             List<OrderItem> orderBy, Long limit, Long offset,
                             SelectStmt fromSubquery) implements Stmt {}

    public interface Expr {}
    public record Literal(Object value) implements Expr {}
    public record ColumnRef(String name) implements Expr {}
    public record ParamRef(int index) implements Expr {}
    public record Binary(String op, Expr left, Expr right) implements Expr {}
    public record Unary(String op, Expr expr) implements Expr {}
    public record IsNull(Expr expr, boolean negated) implements Expr {}
    public record InList(Expr expr, List<Expr> values, boolean negated) implements Expr {}
    public record Between(Expr expr, Expr low, Expr high, boolean negated) implements Expr {}
    public record Like(Expr expr, Expr pattern, boolean negated) implements Expr {}
    public record FuncCall(String name, List<Expr> args, boolean star) implements Expr {}

    // ---------- Lexer ----------
    private enum T { IDENT, STRING, NUMBER, PARAM, SYMBOL, EOF }

    private record Token(T type, String text, int pos) {
        boolean isKw(String kw) {
            return type == T.IDENT && text.equalsIgnoreCase(kw);
        }
    }

    private static List<Token> tokenize(String sql) {
        List<Token> tokens = new ArrayList<>();
        int i = 0, n = sql.length();
        while (i < n) {
            char c = sql.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            if (c == '-' && i + 1 < n && sql.charAt(i + 1) == '-') {
                i += 2;
                while (i < n && sql.charAt(i) != '\n') i++;
                continue;
            }
            if (c == '/' && i + 1 < n && sql.charAt(i + 1) == '*') {
                int end = sql.indexOf("*/", i + 2);
                if (end < 0) throw new ZDbException("注释未闭合");
                i = end + 2;
                continue;
            }
            if (c == '\'') {
                int start = i++;
                StringBuilder sb = new StringBuilder();
                while (i < n) {
                    char ch = sql.charAt(i++);
                    if (ch == '\'') {
                        if (i < n && sql.charAt(i) == '\'') {
                            sb.append('\'');
                            i++;
                        } else {
                            break;
                        }
                    } else {
                        sb.append(ch);
                    }
                }
                tokens.add(new Token(T.STRING, sb.toString(), start));
                continue;
            }
            if (c == '"' || c == '`') {
                char quote = c;
                int start = i++;
                StringBuilder sb = new StringBuilder();
                while (i < n && sql.charAt(i) != quote) sb.append(sql.charAt(i++));
                if (i >= n) throw new ZDbException("标识符引号未闭合");
                i++;
                tokens.add(new Token(T.IDENT, sb.toString(), start));
                continue;
            }
            if (Character.isDigit(c)) {
                int start = i;
                while (i < n && Character.isDigit(sql.charAt(i))) i++;
                if (i < n && sql.charAt(i) == '.') {
                    i++;
                    while (i < n && Character.isDigit(sql.charAt(i))) i++;
                }
                if (i < n && (sql.charAt(i) == 'e' || sql.charAt(i) == 'E')) {
                    i++;
                    if (i < n && (sql.charAt(i) == '+' || sql.charAt(i) == '-')) i++;
                    while (i < n && Character.isDigit(sql.charAt(i))) i++;
                }
                tokens.add(new Token(T.NUMBER, sql.substring(start, i), start));
                continue;
            }
            if (Character.isLetter(c) || c == '_' || c == '$') {
                int start = i;
                while (i < n && (Character.isLetterOrDigit(sql.charAt(i)) || sql.charAt(i) == '_' || sql.charAt(i) == '$')) i++;
                tokens.add(new Token(T.IDENT, sql.substring(start, i), start));
                continue;
            }
            if (c == '?') {
                tokens.add(new Token(T.PARAM, "?", i++));
                continue;
            }
            if (c == '|' && i + 1 < n && sql.charAt(i + 1) == '|') {
                tokens.add(new Token(T.SYMBOL, "||", i));
                i += 2;
                continue;
            }
            if (c == '<' && i + 1 < n && (sql.charAt(i + 1) == '=' || sql.charAt(i + 1) == '>')) {
                tokens.add(new Token(T.SYMBOL, sql.substring(i, i + 2), i));
                i += 2;
                continue;
            }
            if (c == '>' && i + 1 < n && sql.charAt(i + 1) == '=') {
                tokens.add(new Token(T.SYMBOL, ">=", i));
                i += 2;
                continue;
            }
            if (c == '!' && i + 1 < n && sql.charAt(i + 1) == '=') {
                tokens.add(new Token(T.SYMBOL, "!=", i));
                i += 2;
                continue;
            }
            if ("=<>+-*/%(),.;".indexOf(c) >= 0) {
                tokens.add(new Token(T.SYMBOL, String.valueOf(c), i++));
                continue;
            }
            throw new ZDbException("无法识别的字符 '" + c + "' at " + i);
        }
        tokens.add(new Token(T.EOF, "", n));
        return tokens;
    }

    // ---------- Parser ----------
    private final List<Token> tokens;
    private int pos;
    private int paramIndex;

    private SqlParser(String sql) {
        this.tokens = tokenize(sql);
    }

    public static Stmt parse(String sql) {
        return new SqlParser(sql).parseStatement();
    }

    private Token peek() {
        return tokens.get(pos);
    }

    private Token next() {
        return tokens.get(pos++);
    }

    private boolean atEnd() {
        return peek().type == T.EOF;
    }

    private boolean matchSym(String s) {
        if (peek().type == T.SYMBOL && peek().text.equals(s)) {
            pos++;
            return true;
        }
        return false;
    }

    private void expectSym(String s) {
        if (!matchSym(s)) throw error("期望 '" + s + "'");
    }

    private boolean matchKw(String kw) {
        if (peek().isKw(kw)) {
            pos++;
            return true;
        }
        return false;
    }

    private void expectKw(String kw) {
        if (!matchKw(kw)) throw error("期望关键字 " + kw);
    }

    private String expectIdent() {
        Token t = peek();
        if (t.type != T.IDENT) throw error("期望标识符");
        pos++;
        return t.text;
    }

    private ZDbException error(String msg) {
        Token t = peek();
        return new ZDbException("SQL 语法错误: " + msg + " (位置 " + t.pos + ", 附近 '" + t.text + "')");
    }

    private Stmt parseStatement() {
        if (atEnd()) throw new ZDbException("SQL 不能为空");
        Token first = peek();
        if (first.type != T.IDENT) throw error("期望语句关键字");
        String kw = first.text.toUpperCase(Locale.ROOT);
        Stmt stmt = switch (kw) {
            case "CREATE" -> parseCreate();
            case "DROP" -> parseDrop();
            case "INSERT" -> parseInsert();
            case "SELECT" -> parseSelectOrUnion();
            case "UPDATE" -> parseUpdate();
            case "DELETE" -> parseDelete();
            case "TRUNCATE" -> {
                next();
                matchKw("TABLE");
                yield new TruncateStmt(expectIdent());
            }
            case "BEGIN" -> {
                next();
                matchKw("TRANSACTION");
                yield new BeginStmt();
            }
            case "START" -> {
                next();
                expectKw("TRANSACTION");
                yield new BeginStmt();
            }
            case "COMMIT" -> {
                next();
                yield new CommitStmt();
            }
            case "ROLLBACK" -> {
                next();
                if (matchKw("TO")) {
                    matchKw("SAVEPOINT");
                    yield new RollbackToStmt(expectIdent());
                }
                yield new RollbackStmt();
            }
            case "SAVEPOINT" -> {
                next();
                yield new SavepointStmt(expectIdent());
            }
            case "RELEASE" -> {
                next();
                matchKw("SAVEPOINT");
                yield new ReleaseSavepointStmt(expectIdent());
            }
            case "CHECKPOINT" -> {
                next();
                yield new CheckpointStmt();
            }
            case "SHOW" -> {
                next();
                if (matchKw("TABLES")) yield new ShowTablesStmt();
                if (matchKw("METRICS")) yield new ShowMetricsStmt();
                if (matchKw("SLOW_QUERIES")) yield new ShowSlowQueriesStmt();
                if (matchKw("BINLOG")) {
                    Long limit = null;
                    if (matchKw("LIMIT")) {
                        Token n = next();
                        if (n.type != T.NUMBER) throw error("SHOW BINLOG LIMIT 需要数字");
                        try {
                            limit = Long.parseLong(n.text);
                        } catch (NumberFormatException e) {
                            throw error("SHOW BINLOG LIMIT 需要整数");
                        }
                    }
                    yield new ShowBinlogStmt(limit);
                }
                if (matchKw("RECOVERY")) yield new ShowRecoveryStmt();
                throw error("SHOW 只支持 TABLES / METRICS / SLOW_QUERIES / BINLOG / RECOVERY");
            }
            case "DESCRIBE", "DESC" -> {
                next();
                yield new DescribeStmt(expectIdent());
            }
            default -> throw error("不支持的语句 " + first.text);
        };
        matchSym(";");
        if (!atEnd()) throw error("语句末尾有多余内容");
        return stmt;
    }

    private Stmt parseCreate() {
        next();
        if (matchKw("TABLE")) return parseCreateTable();
        boolean unique = matchKw("UNIQUE");
        if (matchKw("INDEX")) return parseCreateIndex(unique);
        throw error("CREATE 只支持 TABLE / [UNIQUE] INDEX");
    }

    private CreateTableStmt parseCreateTable() {
        boolean ifNotExists = false;
        if (matchKw("IF")) {
            expectKw("NOT");
            expectKw("EXISTS");
            ifNotExists = true;
        }
        String tableName = expectIdent();
        expectSym("(");
        List<ColumnSpec> cols = new ArrayList<>();
        List<String> pk = new ArrayList<>();
        List<UniqueKey> uniques = new ArrayList<>();
        while (true) {
            if (matchKw("PRIMARY")) {
                expectKw("KEY");
                List<String> keys = parseIdentList();
                pk.addAll(keys);
            } else if (matchKw("UNIQUE")) {
                matchKw("KEY");
                uniques.add(new UniqueKey(parseIdentList()));
            } else if (matchKw("CONSTRAINT")) {
                matchKw("PRIMARY");
                if (matchKw("KEY")) pk.addAll(parseIdentList());
                else if (matchKw("UNIQUE")) uniques.add(new UniqueKey(parseIdentList()));
                else throw error("不支持的表级约束");
            } else {
                cols.add(parseColumnSpec());
            }
            if (!matchSym(",")) break;
        }
        expectSym(")");
        return new CreateTableStmt(tableName, ifNotExists, cols, pk, uniques);
    }

    private ColumnSpec parseColumnSpec() {
        String name = expectIdent();
        String typeName = expectIdent();
        DataType type;
        try {
            type = DataType.parse(typeName);
        } catch (IllegalArgumentException e) {
            throw error(e.getMessage());
        }
        int length = -1;
        if (matchSym("(")) {
            length = Integer.parseInt(next().text);
            if (matchSym(",")) next();
            expectSym(")");
        }
        boolean nullable = true, primaryKey = false, unique = false, autoInc = false;
        Expr defaultExpr = null;
        while (isColumnFlag()) {
            if (matchKw("NOT")) {
                expectKw("NULL");
                nullable = false;
            } else if (matchKw("NULL")) {
                nullable = true;
            } else if (matchKw("PRIMARY")) {
                expectKw("KEY");
                primaryKey = true;
                nullable = false;
            } else if (matchKw("UNIQUE")) {
                unique = true;
            } else if (matchKw("AUTO_INCREMENT") || matchKw("IDENTITY") || matchKw("AUTOINCREMENT")) {
                autoInc = true;
            } else if (matchKw("DEFAULT")) {
                defaultExpr = parseAdditive();
            } else {
                break;
            }
        }
        if (autoInc && type != DataType.INT && type != DataType.BIGINT) {
            throw error("AUTO_INCREMENT 只支持 INT/BIGINT");
        }
        return new ColumnSpec(name, type, length, nullable, primaryKey, unique, autoInc, defaultExpr);
    }

    private boolean isColumnFlag() {
        if (peek().type != T.IDENT) return false;
        String t = peek().text.toUpperCase(Locale.ROOT);
        return switch (t) {
            case "NOT", "NULL", "PRIMARY", "UNIQUE", "AUTO_INCREMENT", "IDENTITY", "AUTOINCREMENT", "DEFAULT" -> true;
            default -> false;
        };
    }

    private List<String> parseIdentList() {
        expectSym("(");
        List<String> cols = new ArrayList<>();
        while (true) {
            cols.add(expectIdent());
            if (!matchSym(",")) break;
        }
        expectSym(")");
        return cols;
    }

    private CreateIndexStmt parseCreateIndex(boolean unique) {
        boolean ifNotExists = false;
        if (matchKw("IF")) {
            expectKw("NOT");
            expectKw("EXISTS");
            ifNotExists = true;
        }
        String indexName = expectIdent();
        expectKw("ON");
        String table = expectIdent();
        List<String> cols = parseIdentList();
        return new CreateIndexStmt(indexName, table, unique, ifNotExists, cols);
    }

    private Stmt parseDrop() {
        next();
        if (matchKw("TABLE")) {
            boolean ifExists = false;
            if (matchKw("IF")) {
                expectKw("EXISTS");
                ifExists = true;
            }
            return new DropTableStmt(expectIdent(), ifExists);
        }
        if (matchKw("INDEX")) {
            boolean ifExists = false;
            if (matchKw("IF")) {
                expectKw("EXISTS");
                ifExists = true;
            }
            String name = expectIdent();
            String table = null;
            if (matchKw("ON")) table = expectIdent();
            return new DropIndexStmt(name, table, ifExists);
        }
        throw error("DROP 只支持 TABLE / INDEX");
    }

    private Stmt parseInsert() {
        next();
        expectKw("INTO");
        String table = expectIdent();
        List<String> columns = null;
        if (matchSym("(")) {
            columns = new ArrayList<>();
            while (true) {
                columns.add(expectIdent());
                if (!matchSym(",")) break;
            }
            expectSym(")");
        }
        List<List<Expr>> rows = new ArrayList<>();
        if (matchKw("DEFAULT")) {
            expectKw("VALUES");
            rows.add(new ArrayList<>());
        } else {
            expectKw("VALUES");
            do {
                expectSym("(");
                List<Expr> row = new ArrayList<>();
                if (!matchSym(")")) {
                    while (true) {
                        if (matchKw("DEFAULT")) row.add(new Literal(DEFAULT_MARKER));
                        else row.add(parseExpr());
                        if (!matchSym(",")) break;
                    }
                    expectSym(")");
                }
                rows.add(row);
            } while (matchSym(","));
        }
        return new InsertStmt(table, columns, rows);
    }

    public static final Object DEFAULT_MARKER = new Object();

    private Stmt parseSelectOrUnion() {
        List<SelectStmt> parts = new ArrayList<>();
        List<Boolean> allFlags = new ArrayList<>();
        parts.add(parseSelect());
        while (matchKw("UNION")) {
            boolean all = matchKw("ALL");
            allFlags.add(all);
            parts.add(parseSelect());
        }
        return parts.size() == 1 ? parts.get(0) : new UnionStmt(parts, allFlags);
    }

    private SelectStmt parseSelect() {
        next();
        boolean distinct = matchKw("DISTINCT");
        List<SelectItem> items = new ArrayList<>();
        while (true) {
            if (matchSym("*")) {
                items.add(new SelectItem(null, null, true, null));
            } else if (peek().type == T.IDENT && tokens.get(pos + 1).type == T.SYMBOL
                    && tokens.get(pos + 1).text.equals(".") && tokens.get(pos + 2).type == T.SYMBOL
                    && tokens.get(pos + 2).text.equals("*")) {
                String starTable = peek().text;
                pos += 3;
                items.add(new SelectItem(null, null, true, starTable));
            } else {
                Expr e = parseExpr();
                String alias = null;
                if (matchKw("AS")) {
                    alias = expectIdent();
                } else if (peek().type == T.IDENT && !isClauseKeyword(peek().text) && !isJoinKeyword(peek().text)) {
                    alias = expectIdent();
                }
                items.add(new SelectItem(e, alias, false, null));
            }
            if (!matchSym(",")) break;
        }
        String table = null;
        String alias = null;
        SelectStmt fromSubquery = null;
        List<Join> joins = new ArrayList<>();
        if (matchKw("FROM")) {
            if (matchSym("(")) {
                fromSubquery = parseSelect();
                expectSym(")");
                alias = parseOptionalAlias();
            } else {
                table = expectIdent();
                alias = parseOptionalAlias();
                while (true) {
                    boolean left = false;
                    if (matchKw("INNER")) {
                        expectKw("JOIN");
                    } else if (matchKw("LEFT")) {
                        matchKw("OUTER");
                        expectKw("JOIN");
                        left = true;
                    } else if (matchKw("JOIN")) {
                        // 默认 INNER JOIN
                    } else {
                        break;
                    }
                    String jt = expectIdent();
                    String ja = parseOptionalAlias();
                    expectKw("ON");
                    Expr on = parseExpr();
                    joins.add(new Join(jt, ja, left, on));
                }
            }
        }
        Expr where = null;
        List<Expr> groupBy = new ArrayList<>();
        Expr having = null;
        List<OrderItem> orderBy = new ArrayList<>();
        Long limit = null, offset = null;
        if (matchKw("WHERE")) where = parseExpr();
        if (matchKw("GROUP")) {
            expectKw("BY");
            do {
                groupBy.add(parseExpr());
            } while (matchSym(","));
        }
        if (matchKw("HAVING")) having = parseExpr();
        if (matchKw("ORDER")) {
            expectKw("BY");
            do {
                Expr expr = parseExpr();
                boolean desc = false;
                if (matchKw("DESC")) desc = true;
                else matchKw("ASC");
                orderBy.add(new OrderItem(expr, desc));
            } while (matchSym(","));
        }
        if (matchKw("LIMIT")) {
            limit = Long.parseLong(next().text);
            if (matchKw("OFFSET")) offset = Long.parseLong(next().text);
        }
        if (matchKw("OFFSET")) offset = Long.parseLong(next().text);
        return new SelectStmt(items, distinct, table, alias, joins, where, groupBy, having, orderBy, limit, offset, fromSubquery);
    }

    private String parseOptionalAlias() {
        if (matchKw("AS")) return expectIdent();
        if (peek().type == T.IDENT && !isClauseKeyword(peek().text) && !isJoinKeyword(peek().text)) {
            return expectIdent();
        }
        return null;
    }

    private boolean isJoinKeyword(String text) {
        String t = text.toUpperCase(Locale.ROOT);
        return switch (t) {
            case "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "ON" -> true;
            default -> false;
        };
    }

    private boolean isClauseKeyword(String text) {
        String t = text.toUpperCase(Locale.ROOT);
        return switch (t) {
            case "FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "AND", "OR", "UNION", "ASC", "DESC", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "ON" -> true;
            default -> false;
        };
    }

    private Stmt parseUpdate() {
        next();
        String table = expectIdent();
        expectKw("SET");
        List<Assignment> assignments = new ArrayList<>();
        do {
            String col = expectIdent();
            expectSym("=");
            assignments.add(new Assignment(col, parseExpr()));
        } while (matchSym(","));
        Expr where = null;
        if (matchKw("WHERE")) where = parseExpr();
        return new UpdateStmt(table, assignments, where);
    }

    private Stmt parseDelete() {
        next();
        expectKw("FROM");
        String table = expectIdent();
        Expr where = null;
        if (matchKw("WHERE")) where = parseExpr();
        return new DeleteStmt(table, where);
    }

    // ---------- Expressions ----------
    public Expr parseExpr() {
        return parseOr();
    }

    private Expr parseOr() {
        Expr left = parseAnd();
        while (matchKw("OR")) left = new Binary("OR", left, parseAnd());
        return left;
    }

    private Expr parseAnd() {
        Expr left = parseNot();
        while (matchKw("AND")) left = new Binary("AND", left, parseNot());
        return left;
    }

    private Expr parseNot() {
        if (matchKw("NOT")) return new Unary("NOT", parseNot());
        return parseComparison();
    }

    private Expr parseComparison() {
        Expr left = parseAdditive();
        while (true) {
            if (matchKw("IS")) {
                boolean neg = matchKw("NOT");
                expectKw("NULL");
                left = new IsNull(left, neg);
                continue;
            }
            boolean neg = false;
            int save = pos;
            if (matchKw("NOT")) neg = true;
            if (matchKw("IN")) {
                expectSym("(");
                List<Expr> vals = new ArrayList<>();
                if (!matchSym(")")) {
                    do {
                        vals.add(parseExpr());
                    } while (matchSym(","));
                    expectSym(")");
                }
                left = new InList(left, vals, neg);
                continue;
            }
            if (matchKw("BETWEEN")) {
                Expr low = parseAdditive();
                expectKw("AND");
                Expr high = parseAdditive();
                left = new Between(left, low, high, neg);
                continue;
            }
            if (matchKw("LIKE")) {
                left = new Like(left, parseAdditive(), neg);
                continue;
            }
            if (neg) {
                pos = save;
            }
            if (peek().type == T.SYMBOL) {
                String op = peek().text;
                if (op.equals("=") || op.equals("<>") || op.equals("!=") || op.equals("<=")
                        || op.equals(">=") || op.equals("<") || op.equals(">")) {
                    pos++;
                    left = new Binary(op, left, parseAdditive());
                    continue;
                }
            }
            break;
        }
        return left;
    }

    private Expr parseAdditive() {
        Expr left = parseMultiplicative();
        while (peek().type == T.SYMBOL && (peek().text.equals("+") || peek().text.equals("-") || peek().text.equals("||"))) {
            String op = next().text;
            left = new Binary(op, left, parseMultiplicative());
        }
        return left;
    }

    private Expr parseMultiplicative() {
        Expr left = parseUnary();
        while (peek().type == T.SYMBOL && (peek().text.equals("*") || peek().text.equals("/") || peek().text.equals("%"))) {
            String op = next().text;
            left = new Binary(op, left, parseUnary());
        }
        return left;
    }

    private Expr parseUnary() {
        if (matchSym("-")) return new Unary("-", parseUnary());
        if (matchSym("+")) return parseUnary();
        return parsePrimary();
    }

    private Expr parsePrimary() {
        Token t = peek();
        if (t.type == T.NUMBER) {
            next();
            String s = t.text;
            if (s.contains(".") || s.contains("e") || s.contains("E")) {
                if (s.contains("e") || s.contains("E")) return new Literal(Double.parseDouble(s));
                return new Literal(new BigDecimal(s));
            }
            long l = Long.parseLong(s);
            if (l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE) return new Literal((int) l);
            return new Literal(l);
        }
        if (t.type == T.STRING) {
            next();
            return new Literal(t.text);
        }
        if (t.type == T.PARAM) {
            next();
            return new ParamRef(paramIndex++);
        }
        if (matchSym("(")) {
            Expr e = parseExpr();
            expectSym(")");
            return e;
        }
        if (t.type == T.IDENT) {
            String word = t.text;
            String up = word.toUpperCase(Locale.ROOT);
            if (up.equals("NULL")) {
                next();
                return new Literal(null);
            }
            if (up.equals("TRUE") || up.equals("FALSE")) {
                next();
                return new Literal(Boolean.parseBoolean(up.toLowerCase(Locale.ROOT)));
            }
            if (up.equals("CURRENT_TIMESTAMP") || up.equals("CURRENT_DATE") || up.equals("NOW")) {
                next();
                if (matchSym("(")) expectSym(")");
                return new FuncCall("now", List.of(), false);
            }
            if (tokens.get(pos + 1).type == T.SYMBOL && tokens.get(pos + 1).text.equals("(")) {
                next();
                next();
                List<Expr> args = new ArrayList<>();
                boolean star = false;
                if (!matchSym(")")) {
                    if (matchSym("*")) {
                        star = true;
                        expectSym(")");
                    } else {
                        do {
                            args.add(parseExpr());
                        } while (matchSym(","));
                        expectSym(")");
                    }
                }
                return new FuncCall(up, args, star);
            }
            next();
            if (peek().type == T.SYMBOL && peek().text.equals(".")
                    && pos + 1 < tokens.size() && tokens.get(pos + 1).type == T.IDENT) {
                pos++;
                String col = expectIdent();
                return new ColumnRef(word + "." + col);
            }
            return new ColumnRef(word);
        }
        throw error("期望表达式");
    }
}
