package report;

import java.math.BigDecimal;
import java.sql.*;
import java.util.LinkedHashMap;
import java.util.Map;

import static report.JdbcUtil.*;

/**
 * Kavach emergency events (Rear End Collision, SoS, Head On Collision,
 * Roll Back Detected) -> SURAKSHA.REPORT_COLLISION.
 *
 * Safe to re-run: events already in REPORT_COLLISION (same division, loco,
 * date-time, frame number and emergency status) are skipped.
 */
public class ForeignTagReportJob implements ReportJob {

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
                o.FRAME_NUM,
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
                  'Foreign RFID'
              )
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
        FROM base_packets pg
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
              AND sso.FRAME_NUM    = pg.FRAME_NUM
              AND sso.DEST_LOCO_ID = pg.SOURCE_LOCO_ID
            ORDER BY
                ABS((CAST(sm11.DATE_TIME AS DATE) - CAST(pg.DATE_TIME AS DATE)) * 86400),
                sm11.ID DESC
            FETCH FIRST 1 ROW ONLY
        ) station_pkt
        WHERE NOT EXISTS (
            SELECT 1
            FROM SURAKSHA.REPORT_COLLISION rc
            WHERE rc.SOURCE_LOCO_ID   = pg.SOURCE_LOCO_ID
              AND rc.DATE_TIME        = pg.DATE_TIME
              AND rc.DIVISION         = pg.DIVISION
              AND rc.EMERGENCY_STATUS = pg.EMERGENCY_STATUS
              AND (rc.FRAME_NUM = pg.FRAME_NUM
                   OR (rc.FRAME_NUM IS NULL AND pg.FRAME_NUM IS NULL))
        )
        ORDER BY pg.DATE_TIME, pg.M12_ID
        """;

    // ---- insert (REPORT_ID and CREATED_AT are filled by the table) ---------
    private static final String INSERT_SQL = """
        INSERT INTO REPORT_EB (
            date_time, station_id, division, loco_id, loco_frame_no,
            loco_abs_location_m, train_length_m, train_speed_kmph,
            loco_mode, movement_direction, brake_applied, emergency_status,
            last_rfid_tag_id, track_identification_no, info_ack, dest_loco_sos,
            current_signal, current_signal_aspect, next_aspect,
            movement_authority_m, approaching_signal_dist_m,
            ldoubtover, ldoubtunder, auth_type
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """;

    @Override public String name()  { return "foreign"; }
    @Override public String table() { return "SURAKSHA.REPORT_EB"; }

    @Override
    public int load(Connection conn, JobContext ctx) throws SQLException {
        int total = 0, pending = 0, skipped = 0;
        Map<String, Integer> badCounts = new LinkedHashMap<>();

        try  {
            PreparedStatement sel = conn.prepareStatement(SELECT_SQL);
            PreparedStatement ins = conn.prepareStatement(INSERT_SQL);

            sel.setQueryTimeout(ctx.queryTimeoutSec());
            sel.setFetchSize(BATCH_SIZE);
            sel.setTimestamp(1, ctx.from());
            sel.setTimestamp(2, ctx.to());
            sel.setString(3, ctx.division());

            try  {
                ResultSet rs = sel.executeQuery();
                while (rs.next()) {
                    int i = 1;
                    ins.setTimestamp(i++, rs.getTimestamp("DATE_TIME"));
                    copyLong (ins, i++, rs, "STATION_ID");
                    setString(ins, i++, rs.getString("DIVISION"));
                    copyLong (ins, i++, rs, "LOCO_ID");
                    setString(ins, i++, rs.getString("LOCO_FRAME_NO"));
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
            }catch (Exception e){
                System.out.println("Foreign Tag Err");
            }
            if (pending > 0) {
                total += flush(ins);
            }
        }catch (Exception e){
            System.out.println("Foreign Tag Err1");
        }

        if (!badCounts.isEmpty()) {
            ctx.warn("non-numeric values set to NULL: %s", badCounts);
        }
        if (skipped > 0) {
            ctx.warn("rows skipped (SOURCE_LOCO_ID not a number): %d", skipped);
        }
        return total;
    }


}
