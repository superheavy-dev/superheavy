import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import net.snowflake.client.api.resultset.SnowflakeResultSet;

/**
 * Drives Snowflake's JDBC driver through a front door that answers from a local mirror. Started
 * by jdbc.sh with the front door's host and port. Every expected value is written out by hand.
 * Exits non-zero on the first check that fails.
 */
public class JdbcProbe {
    static final String ALL =
        "select id, fare, distance, city, paid, day, started from trips order by id";

    static final List<String> ROWS = List.of(
        "1|12.50|3.2|New York|true|2026-11-30|2026-11-30T08:15:00.123456",
        "2|7.25|1.75|Chicago|false|2026-12-01|2026-12-01T17:45:30",
        "3|-1.00|0.0|São Paulo|null|2026-12-02|null",
        "4|null|null|null|true|null|1999-12-31T23:59:59.999999",
        "12345678901234567890123|99999999.99|-2.5E-10||false|1970-01-01|1970-01-01T00:00");

    static final List<String> COLUMNS = List.of(
        "ID NUMBER 38 0", "FARE NUMBER 10 2", "DISTANCE DOUBLE 0 0", "CITY VARCHAR 16777216 0",
        "PAID BOOLEAN 0 0", "DAY DATE 10 0", "STARTED TIMESTAMPNTZ 27 9");

    static void check(String name, Object got, Object want) {
        if (!got.equals(want)) {
            System.out.println("FAIL " + name + "\n  got:  " + got + "\n  want: " + want);
            System.exit(1);
        }
        System.out.println("ok   " + name);
    }

    static void mirrored(String name, ResultSet rs) throws SQLException {
        String id = rs.unwrap(SnowflakeResultSet.class).getQueryID();
        check(name + ": answered from the mirror", !id.startsWith("01c0ffee"), true);
    }

    static List<String> ids(ResultSet rs) throws SQLException {
        List<String> out = new ArrayList<>();
        while (rs.next()) {
            out.add(rs.getBigDecimal(1).toPlainString());
        }
        return out;
    }

    static String cell(Object value) {
        return value == null ? "null" : value.toString();
    }

    static List<String> rows(ResultSet rs) throws SQLException {
        List<String> out = new ArrayList<>();
        while (rs.next()) {
            BigDecimal id = rs.getBigDecimal(1);
            BigDecimal fare = rs.getBigDecimal(2);
            double distance = rs.getDouble(3);
            Object d = rs.wasNull() ? null : distance;
            String city = rs.getString(4);
            boolean paid = rs.getBoolean(5);
            Object p = rs.wasNull() ? null : paid;
            java.sql.Date day = rs.getDate(6);
            java.sql.Timestamp started = rs.getTimestamp(7);
            out.add(String.join("|", id.toPlainString(), fare == null ? "null" : fare.toPlainString(),
                cell(d), cell(city), cell(p), day == null ? "null" : day.toLocalDate().toString(),
                started == null ? "null" : started.toLocalDateTime().toString()));
        }
        return out;
    }

    static List<String> columns(ResultSetMetaData md) throws SQLException {
        List<String> out = new ArrayList<>();
        for (int i = 1; i <= md.getColumnCount(); i++) {
            out.add(md.getColumnName(i) + " " + md.getColumnTypeName(i) + " " + md.getPrecision(i)
                + " " + md.getScale(i));
        }
        return out;
    }

    static Connection connect(String host, String port, String format) throws SQLException {
        Properties props = new Properties();
        props.put("user", "ALICE");
        props.put("password", "stand-in");
        props.put("JDBC_QUERY_RESULT_FORMAT", format);
        return DriverManager.getConnection("jdbc:snowflake://" + host + ":" + port
            + "/?account=acme&ssl=off&db=SALES&schema=PUBLIC&warehouse=WH&role=ANALYST", props);
    }

    static void session(String host, String port, String format) throws SQLException {
        String tag = format.toLowerCase();
        try (Connection connection = connect(host, port, format);
             Statement statement = connection.createStatement()) {
            try (ResultSet rs = statement.executeQuery("select current_version()")) {
                rs.next();
                check(tag + ": live statement", rs.getString(1), "9.40.1");
            }
            try (ResultSet rs = statement.executeQuery(ALL)) {
                mirrored(tag + ": rows", rs);
                check(tag + ": column metadata", columns(rs.getMetaData()), COLUMNS);
                check(tag + ": row values", rows(rs), ROWS);
            }
            try (ResultSet rs = statement.executeQuery("select * from trips limit 0")) {
                mirrored(tag + ": zero-row probe", rs);
                check(tag + ": zero-row probe metadata", columns(rs.getMetaData()), COLUMNS);
                check(tag + ": zero-row probe rows", rs.next(), false);
            }
            try (PreparedStatement prepared = connection.prepareStatement(ALL)) {
                check(tag + ": prepared metadata before execution",
                    columns(prepared.getMetaData()), COLUMNS);
                try (ResultSet rs = prepared.executeQuery()) {
                    mirrored(tag + ": prepared statement", rs);
                    check(tag + ": prepared statement rows", rows(rs), ROWS);
                }
            }
            try (ResultSet rs = statement.executeQuery("select count(*) from trips")) {
                mirrored(tag + ": count", rs);
                rs.next();
                check(tag + ": count value", rs.getLong(1), 5L);
            }
            statement.execute("alter session set query_tag = 'drivers-e2e'");
            try (ResultSet rs = statement.executeQuery(ALL)) {
                mirrored(tag + ": rows after ALTER SESSION", rs);
                check(tag + ": rows after ALTER SESSION", rows(rs), ROWS);
            }
            try (PreparedStatement prepared = connection.prepareStatement(
                    "select id, city from trips where id = ? order by id")) {
                prepared.setLong(1, 2);
                try (ResultSet rs = prepared.executeQuery()) {
                    mirrored(tag + ": bound statement", rs);
                    rs.next();
                    check(tag + ": bound statement row", rs.getString(2), "Chicago");
                    check(tag + ": bound statement row count", rs.next(), false);
                }
            }
            try (PreparedStatement prepared = connection.prepareStatement(
                    "select id from trips where city = ? or city = ? or id = ? order by id")) {
                prepared.setString(1, "it's");
                prepared.setString(2, "São Paulo");
                prepared.setInt(3, 1);
                try (ResultSet rs = prepared.executeQuery()) {
                    mirrored(tag + ": statement bound with text", rs);
                    check(tag + ": statement bound with text ids", ids(rs), List.of("1", "3"));
                }
            }
            try (PreparedStatement prepared = connection.prepareStatement(
                    "select id from trips where day >= ? and id <= ? order by id")) {
                prepared.setDate(1, java.sql.Date.valueOf("2026-12-01"));
                prepared.setInt(2, 10);
                try (ResultSet rs = prepared.executeQuery()) {
                    mirrored(tag + ": statement bound with a DATE", rs);
                    check(tag + ": statement bound with a DATE ids", ids(rs), List.of("2", "3"));
                }
            }
            try (PreparedStatement prepared = connection.prepareStatement(
                    "select id from trips where started < ? order by id")) {
                prepared.setTimestamp(1, java.sql.Timestamp.valueOf("2026-11-30 08:15:00.123457"));
                try (ResultSet rs = prepared.executeQuery()) {
                    check(tag + ": TIMESTAMP_LTZ bind", "answered", "refused by the stand-in");
                }
            } catch (SQLException e) {
                check(tag + ": TIMESTAMP_LTZ bind sent to Snowflake", e.getErrorCode(), 2003);
            }
            statement.execute("alter session set use_cached_result = false");
            try (ResultSet rs = statement.executeQuery("select count(*) from trips")) {
                check(tag + ": count with the result cache off", "answered", "refused by the stand-in");
            } catch (SQLException e) {
                check(tag + ": count with the result cache off sent to Snowflake", e.getErrorCode(), 2003);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        session(args[0], args[1], "JSON");
        session(args[0], args[1], "ARROW");
        System.out.println("all checks passed");
    }
}
