package report;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static report.JdbcUtil.flush;
import static report.JdbcUtil.setNumber;
import static report.JdbcUtil.setString;

/**
 * Kavach loco movement (onboard -> station packets, MSG_TYPE_12 /
 * MT_11_ONBOARD_STATION) -> SURAKSHA.REPORT_LOCO_MOVEMENT_NMS.
 *
 * Safe to re-run:
 *  1. Station master is reduced to one row per STATION_ID, so the join can't
 *     return the same packet twice.
 *  2. Write is a MERGE (insert only when M12_ID is not there), so packets
 *     already loaded are skipped and can never raise ORA-00001.
 */
public class LocoMovementNmsReportJob implements ReportJob {

    /** How many bad values to log per column per task (the rest are only counted). */
    private static final int MAX_BAD_VALUE_LOGS = 5;

    /** Fixed columns 1..6, set individually in load(). */
    private static final String[] FIXED_COLUMNS = {
            "M12_ID", "DATE_TIME", "DIVISION", "STATION_ID", "SOURCE_LOCO_ID", "LAST_RFID_TAG"
    };

    /** Columns copied as plain text, in bind order after the fixed columns. */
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
            m.STATIONARY_KAVACH_ID AS STATION_ID,
            m.ONBOARD_ACTIVE_RADIO,
            s.NAME as STATION_NAME,
            s.CODE as STATION_CODE,
            p.SOURCE_LOCO_ID,
            p.SOURCE_LOCO_VERSION,
            p.FRAME_NUM,
            p.ABS_LOCO_LOC,
            p.TRAIN_LENGTH,
            p.TRAIN_SPEED,
            p.MOVEMENT_DIR,
            p.EMERGENCY_STATUS,
            p.LOCO_MODE,
            p.LAST_RFID_TAG,
            p.TIN,
            p.BRAKE_APPLIED,
            p.L_DOUBTOVER,
            p.L_DOUBTUNDER,
            p.TRAIN_INT,
            p.NEW_MA_REPLY,
            p.LAST_REF_PROFILE_NUM,
            p.SIG_OV,
            p.INFO_ACK,
            p.TAG_DUP,
            p.TAG_LINK_INFO
        FROM MSG_TYPE_12 m
        JOIN MT_11_ONBOARD_STATION p
            ON p.ID = TO_NUMBER(m.PACKET_DATA_ID)
        LEFT JOIN (
            -- one row per KAVACH_SUB_SYSTEM_ID (the join key), so a duplicated
            -- station master row can't turn one packet into two
            SELECT KAVACH_SUB_SYSTEM_ID, NAME, CODE,
                   ROW_NUMBER() OVER (PARTITION BY KAVACH_SUB_SYSTEM_ID ORDER BY ROWID) AS RN
            FROM MST_STATION
        ) s
            ON s.KAVACH_SUB_SYSTEM_ID = TO_NUMBER(TRIM(TO_CHAR(m.STATIONARY_KAVACH_ID)) DEFAULT NULL ON CONVERSION ERROR)
           AND s.RN = 1
        WHERE m.PKT_TBL = 'MT_11_ONBOARD_STATION'
          AND m.DATE_TIME >= ?
          AND m.DATE_TIME <  ?
          AND m.DIVISION = ?
        ORDER BY m.DATE_TIME, m.ID
        """;

    // ---- write: MERGE = insert only if M12_ID not already in the table ------
    // (REPORT_ID and CREATED_AT are filled by the table)
    private static final String MERGE_SQL = buildMerge();

    private static String buildMerge() {
        List<String> cols = new ArrayList<>();
        Collections.addAll(cols, FIXED_COLUMNS);
        Collections.addAll(cols, TEXT_COLUMNS);

        List<String> usingCols = new ArrayList<>();
        List<String> srcCols = new ArrayList<>();
        for (String c : cols) {
            usingCols.add("? AS " + c);
            srcCols.add("src." + c);
        }
        return "MERGE INTO SURAKSHA.REPORT_LOCO_MOVEMENT_NMS t "
                + "USING (SELECT " + String.join(", ", usingCols) + " FROM DUAL) src "
                + "ON (t.M12_ID = src.M12_ID) "
                + "WHEN NOT MATCHED THEN INSERT (" + String.join(", ", cols) + ") "
                + "VALUES (" + String.join(", ", srcCols) + ")";
    }

    @Override public String name()  { return "loco_movement_nms"; }
    @Override public String table() { return "SURAKSHA.REPORT_LOCO_MOVEMENT_NMS"; }

    @Override
    public int load(Connection conn, JobContext ctx) throws SQLException {
        int total = 0, pending = 0, skipped = 0;
        Map<String, Integer> badCounts = new LinkedHashMap<>();

        // try-with-resources: statements and result set are always closed
        // (important when this runs every 3 hours: no cursor leaks).
        // No catch here on purpose: an error must reach the runner so it can
        // roll back and mark the task failed; the next run retries it.
        try (PreparedStatement sel = conn.prepareStatement(SELECT_SQL);
             PreparedStatement ins = conn.prepareStatement(MERGE_SQL)) {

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