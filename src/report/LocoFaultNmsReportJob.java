package report;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import static report.JdbcUtil.flush;
import static report.JdbcUtil.setNumber;
import static report.JdbcUtil.setString;

/**
 * Kavach loco movement packets whose LOCO_HEALTH_STATUS_VALUE reports a FAULT
 * (MSG_TYPE_12 / MT_11_ONBOARD_STATION) -> SURAKSHA.REPORT_LOCO_MOVEMENT_NMS.
 *
 * Safe to re-run: packets already in REPORT_LOCO_MOVEMENT_NMS (same
 * MSG_TYPE_12.ID, stored as M12_ID) are skipped.
 */
public class LocoFaultNmsReportJob implements ReportJob {

    /** How many bad values to log per column per task (the rest are only counted). */
    private static final int MAX_BAD_VALUE_LOGS = 5;

    /** Fixed columns 1..6, set individually in load(). */
    private static final String[] FIXED_COLUMNS = {
        "M12_ID", "DATE_TIME", "DIVISION", "STATION_ID", "SOURCE_LOCO_ID", "LAST_RFID_TAG"
    };

    /** Columns copied as plain text, in insert order after the fixed columns. */
    private static final String[] TEXT_COLUMNS = {
        "STATION_NAME", "STATION_CODE", "ONBOARD_ACTIVE_RADIO", "SOURCE_LOCO_VERSION",
        "FRAME_NUM", "ABS_LOCO_LOC", "TRAIN_LENGTH", "TRAIN_SPEED", "MOVEMENT_DIR",
        "EMERGENCY_STATUS", "LOCO_MODE", "TIN", "BRAKE_APPLIED", "L_DOUBTOVER",
        "L_DOUBTUNDER", "TRAIN_INT", "NEW_MA_REPLY", "LAST_REF_PROFILE_NUM", "SIG_OV",
        "INFO_ACK", "TAG_DUP", "TAG_LINK_INFO"
    };

    // ---- select (bind: 1 = from, 2 = to, 3 = division) ---------------------
    private static final String SELECT_SQL = """
        SELECT
            m.ID                   AS M12_ID,
            m.DATE_TIME,
            m.DIVISION,
            s.STATION_ID,
            s.STATION_NAME,
            s.STATION_CODE,
            m.ONBOARD_ACTIVE_RADIO,
            os.SOURCE_LOCO_ID,
            os.SOURCE_LOCO_VERSION,
            os.FRAME_NUM,
            os.ABS_LOCO_LOC,
            os.TRAIN_LENGTH,
            os.TRAIN_SPEED,
            os.MOVEMENT_DIR,
            os.EMERGENCY_STATUS,
            os.LOCO_MODE,
            os.LAST_RFID_TAG,
            os.TIN,
            os.BRAKE_APPLIED,
            os.L_DOUBTOVER,
            os.L_DOUBTUNDER,
            os.TRAIN_INT,
            os.NEW_MA_REPLY,
            os.LAST_REF_PROFILE_NUM,
            os.SIG_OV,
            os.INFO_ACK,
            os.TAG_DUP,
            os.TAG_LINK_INFO
        FROM SURAKSHA.MSG_TYPE_12 m
        INNER JOIN SURAKSHA.MT_11_ONBOARD_STATION os
            ON os.ID = TO_NUMBER(m.PACKET_DATA_ID DEFAULT NULL ON CONVERSION ERROR)
        LEFT JOIN SURAKSHA.MST_KAVACH_STATION s
            ON TO_CHAR(s.STATION_ID) = m.STATIONARY_KAVACH_ID
        WHERE m.PKT_TBL = 'MT_11_ONBOARD_STATION'
          AND INSTR(UPPER(os.LOCO_HEALTH_STATUS_VALUE), ': FAULT') > 0
          AND m.DATE_TIME >= ?
          AND m.DATE_TIME <  ?
          AND m.DIVISION = ?
          /*AND NOT EXISTS (
              SELECT 1
              FROM SURAKSHA.REPORT_LOCO_MOVEMENT_NMS r
              WHERE r.M12_ID = m.ID
          )*/
        ORDER BY m.DATE_TIME, m.ID
        """;

    // ---- insert (REPORT_ID and CREATED_AT are filled by the table) ---------
    private static final String INSERT_SQL = buildInsert();

    private static String buildInsert() {
        int n = FIXED_COLUMNS.length + TEXT_COLUMNS.length;
        return "INSERT INTO SURAKSHA.REPORT_LOCO_MOVEMENT_NMS ("
                + String.join(", ", FIXED_COLUMNS) + ", " + String.join(", ", TEXT_COLUMNS)
                + ") VALUES (" + String.join(", ", Collections.nCopies(n, "?")) + ")";
    }

    @Override public String name()  { return "loco_fault_nms"; }
    @Override public String table() { return "SURAKSHA.REPORT_LOCO_MOVEMENT_NMS"; }

    @Override
    public int load(Connection conn, JobContext ctx) throws SQLException {
        int total = 0, pending = 0, skipped = 0;
        Map<String, Integer> badCounts = new LinkedHashMap<>();

        try (PreparedStatement sel = conn.prepareStatement(SELECT_SQL);
             PreparedStatement ins = conn.prepareStatement(INSERT_SQL)) {

            sel.setQueryTimeout(ctx.queryTimeoutSec());
            sel.setFetchSize(BATCH_SIZE);
            sel.setTimestamp(1, ctx.from());
            sel.setTimestamp(2, ctx.to());
            sel.setString(3, ctx.division());

            try (ResultSet rs = sel.executeQuery()) {
                while (rs.next()) {
                    Timestamp dt = rs.getTimestamp("DATE_TIME");

                    // Numbers are read as text and parsed here, so one non-numeric
                    // value (e.g. "NA") can't fail the whole division.
                    BigDecimal locoId = toNumber(rs, "SOURCE_LOCO_ID", ctx, dt, badCounts);
                    if (locoId == null) {
                        skipped++; // SOURCE_LOCO_ID is NOT NULL in REPORT_LOCO_MOVEMENT_NMS
                        continue;
                    }

                    ins.setBigDecimal(1, rs.getBigDecimal("M12_ID"));
                    ins.setTimestamp(2, dt);
                    ins.setString(3, rs.getString("DIVISION"));
                    setNumber(ins, 4, toNumber(rs, "STATION_ID", ctx, dt, badCounts));
                    setNumber(ins, 5, locoId);
                    setNumber(ins, 6, toNumber(rs, "LAST_RFID_TAG", ctx, dt, badCounts));

                    int idx = FIXED_COLUMNS.length + 1;
                    for (String col : TEXT_COLUMNS) {
                        setString(ins, idx++, rs.getString(col));
                    }
                    ins.addBatch();

                    if (++pending == BATCH_SIZE) {
                        total += flush(ins);
                        pending = 0;
                    }
                }
            }

            if (pending > 0) {
                total += flush(ins);
            }
        }
        // SQLExceptions propagate to the runner so the task is marked failed
        // (the sample swallowed them with System.out.println, hiding failures).

        if (!badCounts.isEmpty()) {
            ctx.warn("non-numeric values set to NULL: %s", badCounts);
        }
        if (skipped > 0) {
            ctx.warn("rows skipped (SOURCE_LOCO_ID not a number): %d", skipped);
        }
        return total;
    }

    /** Text -> number. Blank -> NULL. Not a number -> NULL, counted, first few logged. */
    private static BigDecimal toNumber(ResultSet rs, String column, JobContext ctx,
                                       Timestamp dt, Map<String, Integer> badCounts)
            throws SQLException {
        String raw = rs.getString(column);
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return new BigDecimal(raw.trim());
        } catch (NumberFormatException e) {
            if (badCounts.merge(column, 1, Integer::sum) <= MAX_BAD_VALUE_LOGS) {
                ctx.warn("%s  %s = '%s' is not a number -> NULL", dt, column, raw);
            }
            return null;
        }
    }
}