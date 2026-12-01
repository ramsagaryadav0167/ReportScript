package report;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

import static report.JdbcUtil.copyLong;
import static report.JdbcUtil.flush;
import static report.JdbcUtil.setString;

/**
 * "Emergency Brake by Kavach" packets -> REPORT_EB.
 *
 * loco_frame_no  = frame time in seconds of day   ('07:20:40' -> '26440')
 * loco_frame_no1 = frame time as received         ('07:20:40')
 *
 * Rows already in REPORT_EB (same date_time, loco_id, loco_frame_no; NULL frame
 * numbers compare equal) are skipped, and repeated packets inside one run are
 * reduced to one row, so the 3-hourly re-runs never insert duplicates. Requires Oracle 12.2+ (ON CONVERSION ERROR).
 */
public class ReportEbLoader implements ReportJob {

    // ---- SQL ---------------------------------------------------------------
    // Parameters: 1 = from (inclusive), 2 = to (exclusive), 3 = division
    private static final String SELECT_SQL = """
        WITH base_packets AS (
            SELECT
                m12.ID AS M12_ID, m12.DATE_TIME, m12.DIVISION, m12.STATIONARY_KAVACH_ID,
                o.ID AS O_ID, o.SOURCE_LOCO_ID, o.FRAME_NUM, o.ABS_LOCO_LOC,
                o.TRAIN_LENGTH, o.TRAIN_SPEED, o.LOCO_MODE, o.MOVEMENT_DIR,
                o.BRAKE_APPLIED, o.EMERGENCY_STATUS, o.LAST_RFID_TAG, o.TIN,
                o.INFO_ACK, o.L_DOUBTOVER, o.L_DOUBTUNDER
            FROM MSG_TYPE_12 m12
            JOIN MT_11_ONBOARD_STATION o
                ON o.ID = TO_NUMBER(m12.PACKET_DATA_ID)
            WHERE m12.PKT_TBL = 'MT_11_ONBOARD_STATION'
              AND m12.DATE_TIME >= ?
              AND m12.DATE_TIME <  ?
              AND m12.DIVISION = ?
              AND o.BRAKE_APPLIED = 'Emergency Brake by Kavach'
        ),
        src AS (
            SELECT
                pg.M12_ID,
                pg.DATE_TIME,
                station_pkt.SOURCE_STN_ILC_IBS_ID AS STATION_ID,
                pg.DIVISION,
                pg.SOURCE_LOCO_ID           AS LOCO_ID,
                pg.FRAME_NUM                AS LOCO_FRAME_NO,
                pg.ABS_LOCO_LOC             AS LOCO_ABS_LOCATION,
                pg.TRAIN_LENGTH,
                pg.TRAIN_SPEED,
                pg.LOCO_MODE,
                pg.MOVEMENT_DIR             AS MOVEMENT_DIRECTION,
                pg.BRAKE_APPLIED,
                pg.EMERGENCY_STATUS,
                pg.LAST_RFID_TAG            AS LAST_RFID_TAG_ID,
                pg.TIN                      AS TRACK_IDENTIFICATION_NO,
                pg.INFO_ACK,
                station_pkt.DEST_LOCO_SOS,
                station_pkt.CUR_SIG_INFO    AS CURRENT_SIGNAL,
                station_pkt.CUR_SIG_ASP     AS CURRENT_SIGNAL_ASPECT,
                station_pkt.NEXT_SIG_ASPECT AS NEXT_ASPECT,
                station_pkt.MA_W_R_T_SIG    AS MOVEMENT_AUTHORITY,
                station_pkt.APPR_SIG_DIST   AS APPROACHING_SIGNAL_DIST,
                pg.L_DOUBTOVER              AS LDOUBTOVER,
                pg.L_DOUBTUNDER             AS LDOUBTUNDER,
                station_pkt.AUTHORITY_TYPE  AS AUTH_TYPE
            FROM base_packets pg
            OUTER APPLY (
                SELECT
                    sso.SOURCE_STN_ILC_IBS_ID,
                    sma.DEST_LOCO_SOS, sma.CUR_SIG_INFO, sma.CUR_SIG_ASP,
                    sma.NEXT_SIG_ASPECT, sma.MA_W_R_T_SIG, sma.APPR_SIG_DIST,
                    sma.AUTHORITY_TYPE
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
                  AND sso.FRAME_NUM    = pg.FRAME_NUM
                  AND sso.DEST_LOCO_ID = pg.SOURCE_LOCO_ID
                ORDER BY
                    ABS((CAST(sm11.DATE_TIME AS DATE) - CAST(pg.DATE_TIME AS DATE)) * 86400),
                    sm11.ID DESC
                FETCH FIRST 1 ROW ONLY
            ) station_pkt
        ),
        conv AS (
            SELECT
                s.M12_ID,
                CAST(s.DATE_TIME AS TIMESTAMP(3)) AS DATE_TIME,
                TO_NUMBER(REGEXP_SUBSTR(TO_CHAR(s.STATION_ID), '-?\\d+') DEFAULT NULL ON CONVERSION ERROR)              AS STATION_ID,
                SUBSTR(s.DIVISION, 1, 50)                                                                               AS DIVISION,
                TO_NUMBER(REGEXP_SUBSTR(TO_CHAR(s.LOCO_ID), '-?\\d+') DEFAULT NULL ON CONVERSION ERROR)                 AS LOCO_ID,
                -- 'HH:MI:SS' -> seconds of day ('07:20:40' -> '26440'); anything else kept as is
                CASE
                    WHEN REGEXP_LIKE(TRIM(TO_CHAR(s.LOCO_FRAME_NO)), '^\\d{1,2}:\\d{1,2}:\\d{1,2}$') THEN
                        TO_CHAR(
                              TO_NUMBER(REGEXP_SUBSTR(TRIM(TO_CHAR(s.LOCO_FRAME_NO)), '\\d+', 1, 1)) * 3600
                            + TO_NUMBER(REGEXP_SUBSTR(TRIM(TO_CHAR(s.LOCO_FRAME_NO)), '\\d+', 1, 2)) * 60
                            + TO_NUMBER(REGEXP_SUBSTR(TRIM(TO_CHAR(s.LOCO_FRAME_NO)), '\\d+', 1, 3)))
                    ELSE SUBSTR(TRIM(TO_CHAR(s.LOCO_FRAME_NO)), 1, 10)
                END                                                                                                     AS LOCO_FRAME_NO,
                SUBSTR(TRIM(TO_CHAR(s.LOCO_FRAME_NO)), 1, 10)                                                           AS LOCO_FRAME_NO1,
                TO_NUMBER(REGEXP_SUBSTR(TO_CHAR(s.LOCO_ABS_LOCATION), '-?\\d+') DEFAULT NULL ON CONVERSION ERROR)       AS LOCO_ABS_LOCATION_M,
                TO_NUMBER(REGEXP_SUBSTR(TO_CHAR(s.TRAIN_LENGTH), '-?\\d+') DEFAULT NULL ON CONVERSION ERROR)            AS TRAIN_LENGTH_M,
                TO_NUMBER(REGEXP_SUBSTR(TO_CHAR(s.TRAIN_SPEED), '-?\\d+') DEFAULT NULL ON CONVERSION ERROR)             AS TRAIN_SPEED_KMPH,
                SUBSTR(s.LOCO_MODE, 1, 30)                                                                              AS LOCO_MODE,
                SUBSTR(s.MOVEMENT_DIRECTION, 1, 30)                                                                     AS MOVEMENT_DIRECTION,
                SUBSTR(s.BRAKE_APPLIED, 1, 100)                                                                         AS BRAKE_APPLIED,
                SUBSTR(s.EMERGENCY_STATUS, 1, 100)                                                                      AS EMERGENCY_STATUS,
                TO_NUMBER(REGEXP_SUBSTR(TO_CHAR(s.LAST_RFID_TAG_ID), '-?\\d+') DEFAULT NULL ON CONVERSION ERROR)        AS LAST_RFID_TAG_ID,
                SUBSTR(s.TRACK_IDENTIFICATION_NO, 1, 100)                                                               AS TRACK_IDENTIFICATION_NO,
                SUBSTR(s.INFO_ACK, 1, 100)                                                                              AS INFO_ACK,
                SUBSTR(s.DEST_LOCO_SOS, 1, 100)                                                                         AS DEST_LOCO_SOS,
                SUBSTR(s.CURRENT_SIGNAL, 1, 100)                                                                        AS CURRENT_SIGNAL,
                SUBSTR(s.CURRENT_SIGNAL_ASPECT, 1, 500)                                                                 AS CURRENT_SIGNAL_ASPECT,
                SUBSTR(s.NEXT_ASPECT, 1, 100)                                                                           AS NEXT_ASPECT,
                TO_NUMBER(REGEXP_SUBSTR(TO_CHAR(s.MOVEMENT_AUTHORITY), '-?\\d+') DEFAULT NULL ON CONVERSION ERROR)      AS MOVEMENT_AUTHORITY_M,
                TO_NUMBER(REGEXP_SUBSTR(TO_CHAR(s.APPROACHING_SIGNAL_DIST), '-?\\d+') DEFAULT NULL ON CONVERSION ERROR) AS APPROACHING_SIGNAL_DIST_M,
                TO_NUMBER(REGEXP_SUBSTR(TO_CHAR(s.LDOUBTOVER), '-?\\d+') DEFAULT NULL ON CONVERSION ERROR)              AS LDOUBTOVER,
                TO_NUMBER(REGEXP_SUBSTR(TO_CHAR(s.LDOUBTUNDER), '-?\\d+') DEFAULT NULL ON CONVERSION ERROR)             AS LDOUBTUNDER,
                SUBSTR(s.AUTH_TYPE, 1, 100)                                                                             AS AUTH_TYPE
            FROM src s
        ),
        -- one row per (date_time, loco_id, loco_frame_no) even if the packet
        -- was received more than once in this window
        uniq AS (
            SELECT c.*,
                   ROW_NUMBER() OVER (
                       PARTITION BY c.DATE_TIME, c.LOCO_ID, c.LOCO_FRAME_NO
                       ORDER BY c.M12_ID) AS RN
            FROM conv c
            WHERE c.STATION_ID IS NOT NULL
              AND c.LOCO_ID IS NOT NULL
        )
        SELECT u.*
        FROM uniq u
        WHERE u.RN = 1
          AND NOT EXISTS (
              SELECT 1
              FROM REPORT_EB r
              WHERE r.date_time = u.DATE_TIME
                AND r.loco_id   = u.LOCO_ID
                AND (r.loco_frame_no = u.LOCO_FRAME_NO
                     OR (r.loco_frame_no IS NULL AND u.LOCO_FRAME_NO IS NULL))
          )
        ORDER BY u.DATE_TIME DESC, u.M12_ID DESC
        """;

    private static final String INSERT_SQL = """
        INSERT INTO REPORT_EB (
            date_time, station_id, division, loco_id, loco_frame_no, loco_frame_no1,
            loco_abs_location_m, train_length_m, train_speed_kmph,
            loco_mode, movement_direction, brake_applied, emergency_status,
            last_rfid_tag_id, track_identification_no, info_ack, dest_loco_sos,
            current_signal, current_signal_aspect, next_aspect,
            movement_authority_m, approaching_signal_dist_m,
            ldoubtover, ldoubtunder, auth_type
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """;

    @Override public String name()  { return "eb"; }
    @Override public String table() { return "REPORT_EB"; }

    @Override
    public int load(Connection conn, JobContext ctx) throws SQLException {
        int total = 0, pending = 0;
        // try-with-resources, and no catch: an error must reach the runner so
        // the division-day is rolled back and retried by the next run.
        try (PreparedStatement sel = conn.prepareStatement(SELECT_SQL);
             PreparedStatement ins = conn.prepareStatement(INSERT_SQL)) {
            sel.setQueryTimeout(ctx.queryTimeoutSec());
            sel.setFetchSize(BATCH_SIZE);
            sel.setTimestamp(1, ctx.from());
            sel.setTimestamp(2, ctx.to());
            sel.setString(3, ctx.division());

            try (ResultSet rs = sel.executeQuery()) {
                while (rs.next()) {
                    int i = 1;
                    ins.setTimestamp(i++, rs.getTimestamp("DATE_TIME"));
                    copyLong (ins, i++, rs, "STATION_ID");
                    setString(ins, i++, rs.getString("DIVISION"));
                    copyLong (ins, i++, rs, "LOCO_ID");
                    setString(ins, i++, rs.getString("LOCO_FRAME_NO"));   // 26440
                    setString(ins, i++, rs.getString("LOCO_FRAME_NO1"));  // 07:20:40
                    copyLong (ins, i++, rs, "LOCO_ABS_LOCATION_M");
                    copyLong (ins, i++, rs, "TRAIN_LENGTH_M");
                    copyLong (ins, i++, rs, "TRAIN_SPEED_KMPH");
                    setString(ins, i++, rs.getString("LOCO_MODE"));
                    setString(ins, i++, rs.getString("MOVEMENT_DIRECTION"));
                    setString(ins, i++, rs.getString("BRAKE_APPLIED"));
                    setString(ins, i++, rs.getString("EMERGENCY_STATUS"));
                    copyLong (ins, i++, rs, "LAST_RFID_TAG_ID");
                    setString(ins, i++, rs.getString("TRACK_IDENTIFICATION_NO"));
                    setString(ins, i++, rs.getString("INFO_ACK"));
                    setString(ins, i++, rs.getString("DEST_LOCO_SOS"));
                    setString(ins, i++, rs.getString("CURRENT_SIGNAL"));
                    setString(ins, i++, rs.getString("CURRENT_SIGNAL_ASPECT"));
                    setString(ins, i++, rs.getString("NEXT_ASPECT"));
                    copyLong (ins, i++, rs, "MOVEMENT_AUTHORITY_M");
                    copyLong (ins, i++, rs, "APPROACHING_SIGNAL_DIST_M");
                    copyLong (ins, i++, rs, "LDOUBTOVER");
                    copyLong (ins, i++, rs, "LDOUBTUNDER");
                    setString(ins, i++, rs.getString("AUTH_TYPE"));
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
        return total;
    }
}