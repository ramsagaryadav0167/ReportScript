package report;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static report.JdbcUtil.setNumber;
import static report.JdbcUtil.setString;

/**
 * Tag-missing events (MT_11_ONBOARD_STATION.TAG_LINK_INFO =
 * 'Duplicate Tag missing' / 'Main Tag missing' / 'Both Tag missing'),
 * matched with the nearest station packet (+/-10 s, same Kavach, same frame,
 * same loco) -> SURAKSHA.REPORT_TAG_MISSING.
 *
 * Upsert on O_ID, so running the same day again (every 3 hours) updates rows
 * instead of duplicating them. Within one batch a repeated O_ID is also safe:
 * each MERGE row sees the earlier ones in the same transaction.
 */
public class ReportTagMissingLoader implements ReportJob {

    // Allowed by CK_TAG_LINK_INFO on the report table
    private static final Set<String> VALID_TAG_LINK_INFO =
            Set.of("Duplicate Tag missing", "Main Tag missing", "Both Tag missing");

    // ---- source query (date range and division are bind variables) --------
    private static final String SELECT_SQL =
            "WITH base_packets AS ( " +
                    "    SELECT m12.ID AS M12_ID, m12.DATE_TIME, m12.DIVISION, m12.STATIONARY_KAVACH_ID, " +
                    "           o.ID AS O_ID, o.SOURCE_LOCO_ID, o.FRAME_NUM, o.ABS_LOCO_LOC, o.TRAIN_SPEED, " +
                    "           o.LOCO_MODE, o.MOVEMENT_DIR, o.LAST_RFID_TAG, o.TIN, " +
                    "           o.TAG_DUP, o.TAG_LINK_INFO, o.L_DOUBTOVER, o.L_DOUBTUNDER " +
                    "    FROM MSG_TYPE_12 m12 " +
                    "    JOIN MT_11_ONBOARD_STATION o ON o.ID = TO_NUMBER(m12.PACKET_DATA_ID) " +
                    "    WHERE m12.PKT_TBL = 'MT_11_ONBOARD_STATION' " +
                    "      AND m12.DATE_TIME >= ? " +
                    "      AND m12.DATE_TIME <  ? " +
                    "      AND m12.DIVISION = ? " +
                    "      AND o.TAG_LINK_INFO IN ('Duplicate Tag missing','Main Tag missing','Both Tag missing') " +
                    "), " +
                    // Station packets for the same day (+/-11 s at the edges), read ONCE per division
                    "stn AS ( " +
                    "    SELECT sm11.ID AS M11_ID, sm11.DATE_TIME AS M11_DATE_TIME, sm11.STATIONARY_KAVACH_ID, " +
                    "           sso.SOURCE_STN_ILC_IBS_ID, ks.STATION_CODE, ks.FIRM AS STATION_OEM, " +
                    "           sso.FRAME_NUM AS STATION_FRAME_NO, sso.DEST_LOCO_ID, sso.REF_PROF_ID, " +
                    "           sso.LAST_REF_RFID, sso.DIST_PKT_START " +
                    "    FROM MSG_TYPE_11_1 sm11 " +
                    "    JOIN MT_11_STATION_ONBOARD sso ON sso.ID = TO_NUMBER(sm11.PACKET_DATA_ID) " +
                    "    LEFT JOIN MST_KAVACH_STATION ks ON TO_CHAR(ks.STATION_ID) = sso.SOURCE_STN_ILC_IBS_ID " +
                    "    WHERE sm11.PKT_TBL = 'MT_11_STATION_ONBOARD' " +
                    "      AND sm11.DATE_TIME >= CAST(? AS TIMESTAMP) - INTERVAL '11' SECOND " +
                    "      AND sm11.DATE_TIME <= CAST(? AS TIMESTAMP) + INTERVAL '11' SECOND " +
                    "      AND (sm11.DIVISION = ? OR sm11.DIVISION IS NULL) " +
                    "), " +
                    // Each event + its closest station packet (same rule as the old OUTER APPLY)
                    "matched AS ( " +
                    "    SELECT pg.*, " +
                    "           s.SOURCE_STN_ILC_IBS_ID, s.STATION_CODE, s.STATION_OEM, s.STATION_FRAME_NO, " +
                    "           s.DEST_LOCO_ID, s.REF_PROF_ID, s.LAST_REF_RFID, s.DIST_PKT_START, " +
                    "           ROW_NUMBER() OVER ( " +
                    "               PARTITION BY pg.M12_ID " +
                    "               ORDER BY ABS((CAST(s.M11_DATE_TIME AS DATE) - CAST(pg.DATE_TIME AS DATE)) * 86400) " +
                    "                        NULLS LAST, s.M11_ID DESC NULLS LAST " +
                    "           ) AS RN " +
                    "    FROM base_packets pg " +
                    "    LEFT JOIN stn s " +
                    "      ON  s.STATIONARY_KAVACH_ID = pg.STATIONARY_KAVACH_ID " +
                    "      AND s.STATION_FRAME_NO = pg.FRAME_NUM " +
                    "      AND s.DEST_LOCO_ID = pg.SOURCE_LOCO_ID " +
                    "      AND s.M11_DATE_TIME >= pg.DATE_TIME - INTERVAL '11' SECOND " +
                    "      AND s.M11_DATE_TIME <= pg.DATE_TIME + INTERVAL '11' SECOND " +
                    "      AND ABS((CAST(s.M11_DATE_TIME AS DATE) - CAST(pg.DATE_TIME AS DATE)) * 86400) <= 10 " +
                    ") " +
                    "SELECT M12_ID, DATE_TIME, DIVISION, SOURCE_LOCO_ID, STATIONARY_KAVACH_ID, " +
                    "       O_ID, FRAME_NUM, ABS_LOCO_LOC, TRAIN_SPEED, LOCO_MODE, " +
                    "       MOVEMENT_DIR, LAST_RFID_TAG, TIN, TAG_DUP, TAG_LINK_INFO, " +
                    "       L_DOUBTOVER, L_DOUBTUNDER, " +
                    "       SOURCE_STN_ILC_IBS_ID, STATION_CODE, STATION_OEM, STATION_FRAME_NO, " +
                    "       DEST_LOCO_ID, REF_PROF_ID, LAST_REF_RFID, DIST_PKT_START " +
                    "FROM matched " +
                    "WHERE RN = 1 " +
                    "ORDER BY DATE_TIME DESC, M12_ID DESC";

    // ---- upsert into the report table (all 24 data columns) ---------------
    private static final String MERGE_SQL =
            "MERGE INTO SURAKSHA.REPORT_TAG_MISSING t " +
                    "USING (SELECT " +
                    "    ? AS DATE_TIME, ? AS DIVISION, ? AS SOURCE_LOCO_ID, ? AS STATIONARY_KAVACH_ID, " +
                    "    ? AS O_ID, ? AS FRAME_NUM, ? AS ABS_LOCO_LOC, ? AS TRAIN_SPEED, ? AS LOCO_MODE, " +
                    "    ? AS MOVEMENT_DIR, ? AS LAST_RFID_TAG, ? AS TIN, ? AS TAG_DUP, ? AS TAG_LINK_INFO, " +
                    "    ? AS L_DOUBTOVER, ? AS L_DOUBTUNDER, ? AS SOURCE_STN_ILC_IBS_ID, ? AS STATION_CODE, " +
                    "    ? AS STATION_OEM, ? AS STATION_FRAME_NO, ? AS DEST_LOCO_ID, ? AS REF_PROF_ID, " +
                    "    ? AS LAST_REF_RFID, ? AS DIST_PKT_START " +
                    "  FROM dual) s " +
                    "ON (t.O_ID = s.O_ID) " +
                    "WHEN MATCHED THEN UPDATE SET " +
                    "    t.DATE_TIME = s.DATE_TIME, t.DIVISION = s.DIVISION, t.SOURCE_LOCO_ID = s.SOURCE_LOCO_ID, " +
                    "    t.STATIONARY_KAVACH_ID = s.STATIONARY_KAVACH_ID, t.FRAME_NUM = s.FRAME_NUM, " +
                    "    t.ABS_LOCO_LOC = s.ABS_LOCO_LOC, t.TRAIN_SPEED = s.TRAIN_SPEED, t.LOCO_MODE = s.LOCO_MODE, " +
                    "    t.MOVEMENT_DIR = s.MOVEMENT_DIR, t.LAST_RFID_TAG = s.LAST_RFID_TAG, t.TIN = s.TIN, " +
                    "    t.TAG_DUP = s.TAG_DUP, t.TAG_LINK_INFO = s.TAG_LINK_INFO, " +
                    "    t.L_DOUBTOVER = s.L_DOUBTOVER, t.L_DOUBTUNDER = s.L_DOUBTUNDER, " +
                    "    t.SOURCE_STN_ILC_IBS_ID = s.SOURCE_STN_ILC_IBS_ID, t.STATION_CODE = s.STATION_CODE, " +
                    "    t.STATION_OEM = s.STATION_OEM, t.STATION_FRAME_NO = s.STATION_FRAME_NO, " +
                    "    t.DEST_LOCO_ID = s.DEST_LOCO_ID, t.REF_PROF_ID = s.REF_PROF_ID, " +
                    "    t.LAST_REF_RFID = s.LAST_REF_RFID, t.DIST_PKT_START = s.DIST_PKT_START " +
                    "WHEN NOT MATCHED THEN INSERT ( " +
                    "    DATE_TIME, DIVISION, SOURCE_LOCO_ID, STATIONARY_KAVACH_ID, O_ID, FRAME_NUM, " +
                    "    ABS_LOCO_LOC, TRAIN_SPEED, LOCO_MODE, MOVEMENT_DIR, LAST_RFID_TAG, TIN, TAG_DUP, " +
                    "    TAG_LINK_INFO, L_DOUBTOVER, L_DOUBTUNDER, SOURCE_STN_ILC_IBS_ID, STATION_CODE, " +
                    "    STATION_OEM, STATION_FRAME_NO, DEST_LOCO_ID, REF_PROF_ID, LAST_REF_RFID, DIST_PKT_START " +
                    ") VALUES ( " +
                    "    s.DATE_TIME, s.DIVISION, s.SOURCE_LOCO_ID, s.STATIONARY_KAVACH_ID, s.O_ID, s.FRAME_NUM, " +
                    "    s.ABS_LOCO_LOC, s.TRAIN_SPEED, s.LOCO_MODE, s.MOVEMENT_DIR, s.LAST_RFID_TAG, s.TIN, s.TAG_DUP, " +
                    "    s.TAG_LINK_INFO, s.L_DOUBTOVER, s.L_DOUBTUNDER, s.SOURCE_STN_ILC_IBS_ID, s.STATION_CODE, " +
                    "    s.STATION_OEM, s.STATION_FRAME_NO, s.DEST_LOCO_ID, s.REF_PROF_ID, s.LAST_REF_RFID, s.DIST_PKT_START )";

    // Leading number of a value; allows a unit after it ("43 m" -> 43, "32264 m" -> 32264)
    private static final Pattern LEADING_NUMBER = Pattern.compile("^\\s*(-?\\d+(?:\\.\\d+)?)");

    @Override public String name()  { return "tagmissing"; }
    @Override public String table() { return "SURAKSHA.REPORT_TAG_MISSING"; }
    @Override public String verb()  { return "merged"; }

    @Override
    public int load(Connection conn, JobContext ctx) throws SQLException {
        int total = 0, pending = 0, skipped = 0;

        try (PreparedStatement sel = conn.prepareStatement(SELECT_SQL);
             PreparedStatement ins = conn.prepareStatement(MERGE_SQL)) {

            sel.setQueryTimeout(ctx.queryTimeoutSec());
            sel.setFetchSize(1000);
            sel.setTimestamp(1, ctx.from());
            sel.setTimestamp(2, ctx.to());
            sel.setString(3, ctx.division());
            sel.setTimestamp(4, ctx.from());      // stn: same day window
            sel.setTimestamp(5, ctx.to());
            sel.setString(6, ctx.division());

            try (ResultSet rs = sel.executeQuery()) {
                while (rs.next()) {
                    String oIdText = rs.getString("O_ID");
                    BigDecimal oId = num(rs, "O_ID", oIdText, ctx);
                    BigDecimal locoId = num(rs, "SOURCE_LOCO_ID", oIdText, ctx);
                    String tagLinkInfo = trimOrNull(rs.getString("TAG_LINK_INFO"));

                    // NOT NULL / CHECK constraints on the report table
                    if (oId == null || locoId == null || !VALID_TAG_LINK_INFO.contains(tagLinkInfo)) {
                        skipped++;
                        continue;
                    }

                    int i = 1;
                    ins.setTimestamp(i++, rs.getTimestamp("DATE_TIME"));                  // DATE_TIME
                    setString(ins, i++, rs.getString("DIVISION"));                        // DIVISION
                    setNumber(ins, i++, locoId);                                          // SOURCE_LOCO_ID
                    setString(ins, i++, rs.getString("STATIONARY_KAVACH_ID"));            // STATIONARY_KAVACH_ID
                    setNumber(ins, i++, oId);                                             // O_ID
                    setString(ins, i++, rs.getString("FRAME_NUM"));                       // FRAME_NUM
                    setString(ins, i++, rs.getString("ABS_LOCO_LOC"));                    // ABS_LOCO_LOC (text, e.g. "1451933 m")
                    setString(ins, i++, rs.getString("TRAIN_SPEED"));                     // TRAIN_SPEED (text, e.g. "22 kmph")
                    setString(ins, i++, rs.getString("LOCO_MODE"));                       // LOCO_MODE
                    setString(ins, i++, rs.getString("MOVEMENT_DIR"));                    // MOVEMENT_DIR
                    setNumber(ins, i++, num(rs, "LAST_RFID_TAG", oIdText, ctx));          // LAST_RFID_TAG
                    setString(ins, i++, rs.getString("TIN"));                             // TIN
                    setString(ins, i++, rs.getString("TAG_DUP"));                         // TAG_DUP
                    setString(ins, i++, tagLinkInfo);                                     // TAG_LINK_INFO
                    setNumber(ins, i++, num(rs, "L_DOUBTOVER", oIdText, ctx));            // L_DOUBTOVER
                    setNumber(ins, i++, num(rs, "L_DOUBTUNDER", oIdText, ctx));           // L_DOUBTUNDER
                    setString(ins, i++, rs.getString("SOURCE_STN_ILC_IBS_ID"));           // SOURCE_STN_ILC_IBS_ID
                    setString(ins, i++, rs.getString("STATION_CODE"));                    // STATION_CODE
                    setString(ins, i++, rs.getString("STATION_OEM"));                     // STATION_OEM
                    setString(ins, i++, rs.getString("STATION_FRAME_NO"));                // STATION_FRAME_NO
                    setNumber(ins, i++, num(rs, "DEST_LOCO_ID", oIdText, ctx));           // DEST_LOCO_ID
                    setString(ins, i++, rs.getString("REF_PROF_ID"));                     // REF_PROF_ID
                    setNumber(ins, i++, num(rs, "LAST_REF_RFID", oIdText, ctx));          // LAST_REF_RFID
                    setNumber(ins, i++, num(rs, "DIST_PKT_START", oIdText, ctx));         // DIST_PKT_START

                    ins.addBatch();
                    total++;

                    if (++pending >= BATCH_SIZE) {
                        ins.executeBatch();
                        pending = 0;
                    }
                }
            }
            if (pending > 0) {
                ins.executeBatch();
            }
        }
        if (skipped > 0) {
            ctx.warn("%d row(s) skipped (O_ID/SOURCE_LOCO_ID invalid or bad TAG_LINK_INFO)", skipped);
        }
        return total;
    }

    /**
     * Reads a column for a NUMBER target column. The value is read as text,
     * a trailing unit is dropped, and anything with no number at all is
     * logged and stored as NULL (instead of failing the whole division).
     */
    private static BigDecimal num(ResultSet rs, String column, String oId, JobContext ctx)
            throws SQLException {
        String raw = rs.getString(column);
        if (raw == null || raw.isBlank()) return null;
        Matcher m = LEADING_NUMBER.matcher(raw);
        if (m.find()) return new BigDecimal(m.group(1));
        ctx.warn("O_ID=%s: column %s has non-numeric value '%s' -> stored as NULL", oId, column, raw);
        return null;
    }

    private static String trimOrNull(String s) {
        return s == null ? null : s.trim();
    }
}