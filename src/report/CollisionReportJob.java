package report;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.LinkedHashMap;
import java.util.Map;

import static report.JdbcUtil.flush;
import static report.JdbcUtil.setNumber;
import static report.JdbcUtil.setString;

/**
 * Kavach emergency events (Rear End Collision, SoS, Head On Collision,
 * Roll Back Detected) -> SURAKSHA.REPORT_COLLISION.
 *
 * Safe to re-run (scheduled every 3 hours): events already in REPORT_COLLISION
 * (same division, loco, date-time, frame number and emergency status) are
 * skipped, and repeated packets inside one run are reduced to one row.
 */
public class CollisionReportJob implements ReportJob {

    /** How many bad values to log per column per task (the rest are only counted). */
    private static final int MAX_BAD_VALUE_LOGS = 5;

    // ---- select (bind: 1 = from, 2 = to, 3 = division) ---------------------
    private static final String SELECT_SQL = """
        WITH base_packets AS (
            SELECT
                m12.ID AS M12_ID,
                m12.DATE_TIME,
                m12.DIVISION,
                m12.STATIONARY_KAVACH_ID,
                o.SOURCE_LOCO_ID,
                o.FRAME_NUM,                 -- time, e.g. '07:20:40'
                o.ABS_LOCO_LOC,
                o.TRAIN_SPEED,
                o.LOCO_MODE,
                o.MOVEMENT_DIR,
                o.EMERGENCY_STATUS,
                o.BRAKE_APPLIED,
                o.LAST_RFID_TAG,
                o.TIN
            FROM MSG_TYPE_12 m12
            JOIN MT_11_ONBOARD_STATION o
                ON o.ID = TO_NUMBER(m12.PACKET_DATA_ID)
            WHERE m12.PKT_TBL = 'MT_11_ONBOARD_STATION'
              AND m12.DATE_TIME >= ?
              AND m12.DATE_TIME <  ?
              AND m12.DIVISION = ?
              AND o.EMERGENCY_STATUS IN (
                  'Rear End Collision',
                  'SoS',
                  'Head On Collision',
                  'Roll Back Detected'
              )
        ),
        -- the same event can arrive more than once (repeated packet): keep one
        uniq_packets AS (
            SELECT b.*,
                   ROW_NUMBER() OVER (
                       PARTITION BY b.DIVISION, b.SOURCE_LOCO_ID, b.DATE_TIME,
                                    b.EMERGENCY_STATUS, b.FRAME_NUM
                       ORDER BY b.M12_ID) AS RN
            FROM base_packets b
        )
        SELECT
            pg.DATE_TIME,
            pg.DIVISION,
            station_pkt.SOURCE_STN_ILC_IBS_ID,
            pg.SOURCE_LOCO_ID,
            pg.FRAME_NUM,
            pg.ABS_LOCO_LOC,
            pg.TRAIN_SPEED,
            pg.LOCO_MODE,
            pg.MOVEMENT_DIR,
            pg.EMERGENCY_STATUS,
            pg.BRAKE_APPLIED,
            pg.LAST_RFID_TAG,
            pg.TIN,
            station_pkt.DEST_LOCO_SOS,
            station_pkt.MA_W_R_T_SIG
        FROM uniq_packets pg
        OUTER APPLY (
            SELECT
                sso.SOURCE_STN_ILC_IBS_ID,
                sma.DEST_LOCO_SOS,
                sma.MA_W_R_T_SIG
            FROM MSG_TYPE_11_1 sm11
            JOIN MT_11_STATION_ONBOARD sso
                ON sso.ID = TO_NUMBER(sm11.PACKET_DATA_ID)
            LEFT JOIN MT_11_STATION_MOVEMENT_AUTHORITY sma
                ON sma.ID = sso.ID
               AND sso.SUB_PKT_TBL = 'MT_11_STATION_MOVEMENT_AUTHORITY'
            WHERE sm11.PKT_TBL = 'MT_11_STATION_ONBOARD'
              AND sm11.STATIONARY_KAVACH_ID = pg.STATIONARY_KAVACH_ID
              AND sm11.DATE_TIME >= pg.DATE_TIME - INTERVAL '11' SECOND
              AND sm11.DATE_TIME <= pg.DATE_TIME + INTERVAL '11' SECOND
              AND ABS((CAST(sm11.DATE_TIME AS DATE) - CAST(pg.DATE_TIME AS DATE)) * 86400) <= 10
              AND (sm11.DIVISION = pg.DIVISION OR sm11.DIVISION IS NULL)
              -- match time to time, e.g. '07:20:40' = '07:20:40'
              AND sso.FRAME_NUM      = pg.FRAME_NUM
              AND sso.DEST_LOCO_ID   = pg.SOURCE_LOCO_ID
            ORDER BY
                ABS((CAST(sm11.DATE_TIME AS DATE) - CAST(pg.DATE_TIME AS DATE)) * 86400),
                sm11.ID DESC
            FETCH FIRST 1 ROW ONLY
        ) station_pkt
        WHERE pg.RN = 1
          AND NOT EXISTS (
            SELECT 1
            FROM SURAKSHA.REPORT_COLLISION rc
            -- explicit safe conversion: a value like 'NA' must not raise ORA-01722
            WHERE rc.SOURCE_LOCO_ID   = TO_NUMBER(TRIM(TO_CHAR(pg.SOURCE_LOCO_ID)) DEFAULT NULL ON CONVERSION ERROR)
              AND rc.DATE_TIME        = pg.DATE_TIME
              AND rc.DIVISION         = pg.DIVISION
              AND rc.EMERGENCY_STATUS = pg.EMERGENCY_STATUS
              -- the report keeps the time in FRAME_NUM1
              AND (rc.FRAME_NUM1 = pg.FRAME_NUM
                   OR (rc.FRAME_NUM1 IS NULL AND pg.FRAME_NUM IS NULL))
        )
        ORDER BY pg.DATE_TIME, pg.M12_ID
        """;

    // ---- insert (REPORT_ID and CREATED_AT are filled by the table) ---------
    private static final String INSERT_SQL = """
        INSERT INTO SURAKSHA.REPORT_COLLISION (
            DATE_TIME, DIVISION, SOURCE_STN_ILC_IBS_ID, SOURCE_LOCO_ID, FRAME_NUM,
            ABS_LOCO_LOC, TRAIN_SPEED, LOCO_MODE, MOVEMENT_DIR, EMERGENCY_STATUS,
            BRAKE_APPLIED, LAST_RFID_TAG, TIN, DEST_LOCO_SOS, MA_W_R_T_SIG,
            FRAME_NUM1
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """;

    @Override public String name()  { return "collision"; }
    @Override public String table() { return "SURAKSHA.REPORT_COLLISION"; }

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
                        skipped++; // SOURCE_LOCO_ID is NOT NULL in REPORT_COLLISION
                        continue;
                    }

                    ins.setTimestamp(1, dt);
                    ins.setString(2, rs.getString("DIVISION"));
                    setString(ins, 3, rs.getString("SOURCE_STN_ILC_IBS_ID"));
                    setNumber(ins, 4, locoId);
                    String frameTime = rs.getString("FRAME_NUM");      // from DB, e.g. "07:20:40"
                    setString(ins, 5, toSeconds(frameTime));           // e.g. "26440"
                    setString(ins, 6, rs.getString("ABS_LOCO_LOC"));   // e.g. "343346 m"
                    setString(ins, 7, rs.getString("TRAIN_SPEED"));
                    setString(ins, 8, rs.getString("LOCO_MODE"));
                    setString(ins, 9, rs.getString("MOVEMENT_DIR"));
                    setString(ins, 10, rs.getString("EMERGENCY_STATUS"));
                    setString(ins, 11, rs.getString("BRAKE_APPLIED"));
                    setNumber(ins, 12, toNumber(rs, "LAST_RFID_TAG", ctx, dt, badCounts));
                    setString(ins, 13, rs.getString("TIN"));
                    setString(ins, 14, rs.getString("DEST_LOCO_SOS"));
                    setString(ins, 15, rs.getString("MA_W_R_T_SIG"));  // e.g. "5264 meters"
                    setString(ins, 16, frameTime);                     // e.g. "07:20:40"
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

    /**
     * "HH:MM:SS" -> seconds since midnight, as text.
     * "07:20:40" -> "26440". Blank or not a valid time -> NULL.
     */
    static String toSeconds(String hhmmss) {
        if (hhmmss == null || hhmmss.isBlank()) {
            return null;
        }
        String[] p = hhmmss.trim().split(":");
        if (p.length != 3) {
            return null;
        }
        try {
            int h = Integer.parseInt(p[0].trim());
            int m = Integer.parseInt(p[1].trim());
            int s = Integer.parseInt(p[2].trim());
            if (h < 0 || h > 23 || m < 0 || m > 59 || s < 0 || s > 59) {
                return null;
            }
            return String.valueOf(h * 3600 + m * 60 + s);
        } catch (NumberFormatException e) {
            return null;
        }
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