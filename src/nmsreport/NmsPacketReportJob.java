package nmsreport;

import report.JobContext;
import report.ReportJob;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Base for the NMS packet reports: copies one parent message table joined to
 * one packet table into a REPORT_NMS_* table, for one division and one day.
 *
 * Step 1 - INSERT new packets (single INSERT ... SELECT on the server).
 *          Re-runs are safe: IGNORE_ROW_ON_DUPKEY_INDEX skips any PACKET_ID
 *          that is already in the target (needs the unique index on PACKET_ID).
 *
 * Step 2 - only for jobs with a sub-packet table (extraJoin / extraColumns):
 *          UPDATE rows that are already in the target for the same
 *          division-day, so old rows get the sub-packet columns too
 *          (e.g. rows loaded before a column was added to the table).
 *          Only rows whose values really differ are updated.
 *
 * Columns: at the first task of a run the job reads the target table's
 * columns and uses only the extraColumns() that exist there. Add a column to
 * the table and the next run fills it - for new AND old rows - with no Java
 * change; a column that is not in the table can never break the load.
 */
public abstract class NmsPacketReportJob implements ReportJob {

    /** Parent message table, e.g. MSG_TYPE_11_1. */
    protected abstract String parentTable();

    /** Packet table; also the PKT_TBL value in the parent. */
    protected abstract String packetTable();

    /** Parent column copied into ACTIVE_RADIO. */
    protected abstract String activeRadioColumn();

    /** Packet columns copied as-is (after DATE_TIME). */
    protected abstract String[] packetColumns();

    /**
     * Optional extra LEFT JOIN(s) after the packet table, e.g. a sub-packet
     * table. Use alias x for the joined table; the packet is alias p.
     * Default: no extra join.
     */
    protected String extraJoin() { return ""; }

    /**
     * Every column the sub-packet (alias x) has, copied under the same name.
     * The ones that are not in the target table are skipped automatically.
     */
    protected String[] extraColumns() { return new String[0]; }

    private volatile String insertSql;
    private volatile String fillSql;          // "" = nothing to fill

    @Override
    public int load(Connection conn, JobContext ctx) throws SQLException {
        prepare(conn);

        // One task = one division-day: [day 00:00, next day 00:00)
        Timestamp from = Timestamp.valueOf(ctx.day().atStartOfDay());
        Timestamp to   = Timestamp.valueOf(ctx.day().plusDays(1).atStartOfDay());

        int rows;
        // Step 1: new packets
        try (PreparedStatement ps = conn.prepareStatement(insertSql)) {
            // To use Main's --timeout here, add the line below with your
            // JobContext's accessor for it (the 4th constructor argument):
            // ps.setQueryTimeout(ctx.timeoutSec());
            ps.setString(1, packetTable());
            ps.setString(2, ctx.division());
            ps.setTimestamp(3, from);
            ps.setTimestamp(4, to);
            rows = ps.executeUpdate();
        }

        // Step 2: fill sub-packet columns of rows already in the table
        if (!fillSql.isEmpty()) {
            try (PreparedStatement ps = conn.prepareStatement(fillSql)) {
                // ps.setQueryTimeout(ctx.timeoutSec());
                ps.setString(1, ctx.division());
                ps.setTimestamp(2, from);
                ps.setTimestamp(3, to);
                rows += ps.executeUpdate();
            }
        }
        return rows;
    }

    /** Builds both statements once per run (first task of this job). */
    private void prepare(Connection conn) throws SQLException {
        if (insertSql != null) return;
        synchronized (this) {
            if (insertSql != null) return;
            List<String> extra = existingExtraColumns(conn);
            fillSql   = extra.isEmpty() ? "" : buildFillSql(extra);
            insertSql = buildInsertSql(extra);
        }
    }

    /** extraColumns() that exist in table(), in the order of extraColumns(). */
    private List<String> existingExtraColumns(Connection conn) throws SQLException {
        List<String> out = new ArrayList<>();
        String[] wanted = extraColumns();
        if (wanted.length == 0) return out;

        Set<String> inTable = new HashSet<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT COLUMN_NAME FROM ALL_TAB_COLUMNS"
                        + " WHERE OWNER = SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') AND TABLE_NAME = ?")) {
            ps.setString(1, table().toUpperCase());
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) inTable.add(rs.getString(1));
            }
        }
        if (inTable.isEmpty()) {
            // Table not visible in the current schema (synonym / other owner):
            // use the full list; Oracle reports any missing column clearly.
            return List.of(wanted);
        }
        for (String c : wanted) {
            if (inTable.contains(c.toUpperCase())) out.add(c);
        }
        return out;
    }

    /** Step 1: INSERT new packets of one division-day. Binds: PKT_TBL, DIVISION, FROM, TO. */
    private String buildInsertSql(List<String> extra) {
        StringBuilder cols = new StringBuilder("PACKET_ID, DATE_TIME");
        StringBuilder sel  = new StringBuilder("p.ID, m.DATE_TIME");
        for (String c : packetColumns()) {
            cols.append(", ").append(c);
            sel.append(", p.").append(c);
        }
        for (String c : extra) {
            cols.append(", ").append(c);
            sel.append(", x.").append(c);
        }
        cols.append(", STATION_ID, STATION_NAME, DIVISION, MESSAGE_SEQUENCE,"
                + " NMS_SYSTEM_ID, SYSTEM_VERSION, ACTIVE_RADIO");
        sel.append(", m.STATIONARY_KAVACH_ID, s.NAME, m.DIVISION, m.MESSAGE_SEQUENCE,"
                + " m.NMS_SYSTEM_ID, m.SYSTEM_VERSION, m.").append(activeRadioColumn());

        return "INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(" + table() + " (PACKET_ID)) */"
                + " INTO " + table() + " (" + cols + ")"
                + " SELECT " + sel
                + " FROM " + parentTable() + " m"
                + " JOIN " + packetTable() + " p"
                + "   ON p.ID = TO_NUMBER(m.PACKET_DATA_ID)"
                + extraJoin()
                + " LEFT JOIN (SELECT KAVACH_SUB_SYSTEM_ID, MIN(NAME) AS NAME"
                + "              FROM MST_STATION GROUP BY KAVACH_SUB_SYSTEM_ID) s"
                + "   ON s.KAVACH_SUB_SYSTEM_ID = TO_NUMBER(m.STATIONARY_KAVACH_ID)"
                + " WHERE m.PKT_TBL = ?"
                + "   AND m.DIVISION = ?"
                + "   AND m.DATE_TIME >= ?"
                + "   AND m.DATE_TIME <  ?";
    }

    /**
     * Step 2: fill the extra columns of rows already in the target, for one
     * division-day. Starts from the (small) report table and reaches the packet
     * and sub-packet rows by ID, so it never scans the big source tables.
     * Binds: DIVISION, FROM, TO.
     */
    private String buildFillSql(List<String> extra) {
        StringBuilder sel = new StringBuilder("t.PACKET_ID");
        StringBuilder set = new StringBuilder();
        StringBuilder chg = new StringBuilder();
        for (String c : extra) {
            sel.append(", x.").append(c);
            set.append(set.length() == 0 ? "" : ", ").append("r.").append(c).append(" = s.").append(c);
            chg.append(chg.length() == 0 ? "" : " OR ")
                    .append("DECODE(r.").append(c).append(", s.").append(c).append(", 0, 1) = 1");
        }
        return "MERGE INTO " + table() + " r"
                + " USING (SELECT " + sel
                + "          FROM " + table() + " t"
                + "          JOIN " + packetTable() + " p"
                + "            ON p.ID = t.PACKET_ID"
                + extraJoin()
                + "         WHERE t.DIVISION = ?"
                + "           AND t.DATE_TIME >= ?"
                + "           AND t.DATE_TIME <  ?) s"
                + " ON (r.PACKET_ID = s.PACKET_ID)"
                + " WHEN MATCHED THEN UPDATE SET " + set
                + " WHERE " + chg;
    }

    /** For tests / logging: the statements this job runs (after the first load). */
    final String insertSql() { return insertSql; }
    final String fillSql()   { return fillSql; }
}