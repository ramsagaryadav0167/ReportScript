package report;

import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;

/** Small JDBC helpers shared by the report jobs. */
public final class JdbcUtil {

    private JdbcUtil() {}

    public static void setString(PreparedStatement ps, int idx, String v) throws SQLException {
        if (v == null) ps.setNull(idx, Types.VARCHAR);
        else ps.setString(idx, v);
    }

    public static void setNumber(PreparedStatement ps, int idx, BigDecimal v) throws SQLException {
        if (v == null) ps.setNull(idx, Types.NUMERIC);
        else ps.setBigDecimal(idx, v);
    }

    /** Copies a nullable NUMBER column from the result set into the statement. */
    public static void copyLong(PreparedStatement ps, int idx, ResultSet rs, String col) throws SQLException {
        long v = rs.getLong(col);
        if (rs.wasNull()) ps.setNull(idx, Types.NUMERIC);
        else ps.setLong(idx, v);
    }

    /** Executes the pending batch and returns rows written. */
    public static int flush(PreparedStatement ps) throws SQLException {
        int n = 0;
        for (int r : ps.executeBatch()) {
            // Oracle often returns SUCCESS_NO_INFO (-2) per row; count it as 1
            n += (r == PreparedStatement.SUCCESS_NO_INFO) ? 1 : Math.max(r, 0);
        }
        ps.clearBatch();
        return n;
    }
}
