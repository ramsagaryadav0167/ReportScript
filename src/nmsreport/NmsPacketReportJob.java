package nmsreport;

import report.JobContext;
import report.ReportJob;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;

/**
 * Base for the NMS packet reports: copies one parent message table joined to
 * one packet table into a REPORT_NMS_* table, for one division and one day.
 *
 * The copy is a single INSERT ... SELECT on the server, so no rows travel
 * through Java. Re-runs are safe: the IGNORE_ROW_ON_DUPKEY_INDEX hint makes
 * Oracle skip any packet whose PACKET_ID is already in the target (it needs
 * the unique index on PACKET_ID from nms_report_ddl.sql).
 *
 * Subclasses only describe their tables and packet columns. A job that also
 * needs a sub-packet table (e.g. station_onboard -> Movement Authority)
 * overrides extraJoin() and extraColumns().
 */
public abstract class NmsPacketReportJob implements ReportJob {

    /** Parent message table, e.g. MSG_TYPE_11_1. */
    protected abstract String parentTable();

    /** Packet table; also the PKT_TBL value in the parent. */
    protected abstract String packetTable();

    /** Parent column copied into ACTIVE_RADIO. */
    protected abstract String activeRadioColumn();

    /** Packet columns copied as-is, in target-table order (after DATE_TIME). */
    protected abstract String[] packetColumns();

    /**
     * Optional extra LEFT JOIN(s) after the packet table, e.g. a sub-packet
     * table. Use alias x for the joined table; the packet is alias p.
     * Default: no extra join.
     */
    protected String extraJoin() { return ""; }

    /** Columns read from alias x (see extraJoin) and copied under the same name. */
    protected String[] extraColumns() { return new String[0]; }

    private volatile String sql;

    @Override
    public int load(Connection conn, JobContext ctx) throws SQLException {
        // One task = one division-day: [day 00:00, next day 00:00)
        Timestamp from = Timestamp.valueOf(ctx.day().atStartOfDay());
        Timestamp to   = Timestamp.valueOf(ctx.day().plusDays(1).atStartOfDay());

        try (PreparedStatement ps = conn.prepareStatement(sql())) {
            // To use Main's --timeout here, add the line below with your
            // JobContext's accessor for it (the 4th constructor argument):
            // ps.setQueryTimeout(ctx.timeoutSec());
            ps.setString(1, packetTable());
            ps.setString(2, ctx.division());
            ps.setTimestamp(3, from);
            ps.setTimestamp(4, to);
            return ps.executeUpdate();
        }
    }

    /** The INSERT ... SELECT, built once per job. */
    final String sql() {
        String s = sql;
        if (s == null) {
            s = buildSql();
            sql = s;
        }
        return s;
    }

    private String buildSql() {
        StringBuilder cols = new StringBuilder("PACKET_ID, DATE_TIME");
        StringBuilder sel  = new StringBuilder("p.ID, m.DATE_TIME");
        for (String c : packetColumns()) {
            cols.append(", ").append(c);
            sel.append(", p.").append(c);
        }
        for (String c : extraColumns()) {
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
}
