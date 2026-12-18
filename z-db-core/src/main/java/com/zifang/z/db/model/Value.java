package com.zifang.z.db.model;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;

public final class Value {
    private static final DateTimeFormatter SPACE_TS = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private Value() {
    }

    public static Object normalize(DataType type, Object value) {
        if (value == null) return null;
        return switch (type) {
            case INT -> toInt(value);
            case BIGINT -> toLong(value);
            case DOUBLE -> toDouble(value);
            case DECIMAL -> toDecimal(value);
            case VARCHAR -> String.valueOf(value);
            case BOOLEAN -> toBoolean(value);
            case TIMESTAMP -> toTimestamp(value);
        };
    }

    private static Integer toInt(Object value) {
        long l = toLong(value);
        if (l < Integer.MIN_VALUE || l > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("INT 溢出: " + value);
        }
        return (int) l;
    }

    private static Long toLong(Object value) {
        if (value instanceof Number n) {
            if (n instanceof Double || n instanceof Float || n instanceof BigDecimal) {
                BigDecimal bd = new BigDecimal(value.toString());
                return bd.longValueExact();
            }
            return n.longValue();
        }
        if (value instanceof String s) {
            try {
                return new BigInteger(s.trim()).longValueExact();
            } catch (ArithmeticException | NumberFormatException e) {
                throw new IllegalArgumentException("无法转换为 BIGINT: " + s);
            }
        }
        throw new IllegalArgumentException("无法转换为 BIGINT: " + value);
    }

    private static Double toDouble(Object value) {
        if (value instanceof Number n) return n.doubleValue();
        if (value instanceof String s) {
            try {
                return Double.parseDouble(s.trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("无法转换为 DOUBLE: " + s);
            }
        }
        throw new IllegalArgumentException("无法转换为 DOUBLE: " + value);
    }

    private static BigDecimal toDecimal(Object value) {
        if (value instanceof BigDecimal bd) return bd;
        if (value instanceof Number n) return new BigDecimal(n.toString());
        if (value instanceof String s) {
            try {
                return new BigDecimal(s.trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("无法转换为 DECIMAL: " + s);
            }
        }
        throw new IllegalArgumentException("无法转换为 DECIMAL: " + value);
    }

    private static Boolean toBoolean(Object value) {
        if (value instanceof Boolean b) return b;
        if (value instanceof Number n) return n.doubleValue() != 0;
        if (value instanceof String s) {
            String t = s.trim().toLowerCase();
            if (t.equals("true") || t.equals("1")) return true;
            if (t.equals("false") || t.equals("0")) return false;
        }
        throw new IllegalArgumentException("无法转换为 BOOLEAN: " + value);
    }

    public static LocalDateTime toTimestamp(Object value) {
        if (value instanceof LocalDateTime ts) return ts;
        if (value instanceof LocalDate d) return d.atStartOfDay();
        if (value instanceof Number n) return java.time.Instant.ofEpochMilli(n.longValue())
                .atZone(java.time.ZoneId.systemDefault()).toLocalDateTime();
        if (value instanceof String s) {
            String t = s.trim();
            try {
                if (t.length() == 10) return LocalDate.parse(t).atStartOfDay();
                if (t.contains("T")) return LocalDateTime.parse(t);
                return LocalDateTime.parse(t, SPACE_TS);
            } catch (DateTimeParseException e) {
                throw new IllegalArgumentException("无法转换为 TIMESTAMP: " + s);
            }
        }
        throw new IllegalArgumentException("无法转换为 TIMESTAMP: " + value);
    }

    public static int compare(Object a, Object b) {
        if (a == b) return 0;
        if (a instanceof LocalDateTime ta) {
            LocalDateTime tb = toTimestamp(b);
            return ta.compareTo(tb);
        }
        if (b instanceof LocalDateTime tb) {
            LocalDateTime ta = toTimestamp(a);
            return ta.compareTo(tb);
        }
        if (a instanceof Number || b instanceof Number) {
            if (a instanceof String sa) {
                try {
                    a = new BigDecimal(sa);
                } catch (NumberFormatException ignored) {
                }
            }
            if (b instanceof String sb) {
                try {
                    b = new BigDecimal(sb);
                } catch (NumberFormatException ignored) {
                }
            }
            if (a instanceof Number && b instanceof Number) {
                return new BigDecimal(a.toString()).compareTo(new BigDecimal(b.toString()));
            }
        }
        if (a instanceof Boolean) {
            if (b instanceof Boolean) return Boolean.compare((Boolean) a, (Boolean) b);
            b = toBoolean(b);
            return Boolean.compare((Boolean) a, (Boolean) b);
        }
        if (a instanceof String sa && b instanceof String sb) return sa.compareTo(sb);
        if (a instanceof Comparable ca && b != null && a.getClass().isAssignableFrom(b.getClass())) {
            @SuppressWarnings("unchecked")
            Comparable<Object> c = (Comparable<Object>) ca;
            return c.compareTo(b);
        }
        return String.valueOf(a).compareTo(String.valueOf(b));
    }

    public static boolean isIntegral(Object value) {
        return value instanceof Integer || value instanceof Long || value instanceof BigInteger;
    }

    public static boolean isNumeric(Object value) {
        return value instanceof Number;
    }
}
