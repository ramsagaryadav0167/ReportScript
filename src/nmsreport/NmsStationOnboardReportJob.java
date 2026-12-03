package nmsreport;

/**
 * MSG_TYPE_11_1 + MT_11_STATION_ONBOARD -> REPORT_NMS_STATION_ONBOARD
 * plus the Movement Authority sub-packet:
 *   MT_11_STATION_ONBOARD.PACKET_DATA_ID -> MT_11_STATION_MOVEMENT_AUTHORITY.ID
 * Packets whose sub-packet is not MA are still loaded, with the MA columns NULL.
 */
public class NmsStationOnboardReportJob extends NmsPacketReportJob {

    /** Sub-packet table. */
    static final String MA_TABLE = "MT_11_STATION_MOVEMENT_AUTHORITY";

    /** SUB_PKT_TBL value that marks an MA packet (check with step 0 of the SQL). */
    static final String MA_SUB_PKT_TBL = "MT_11_STATION_MOVEMENT_AUTHORITY";

    @Override public String name()  { return "station_onboard"; }
    @Override public String table() { return "REPORT_NMS_STATION_ONBOARD"; }

    @Override protected String parentTable()       { return "MSG_TYPE_11_1"; }
    @Override protected String packetTable()       { return "MT_11_STATION_ONBOARD"; }
    @Override protected String activeRadioColumn() { return "STATION_ACTIVE_RADIO"; }

    @Override protected String[] packetColumns() {
        return new String[] {
                "DEST_LOCO_ID", "FRAME_NUM", "SOURCE_STN_ILC_IBS_ID", "SOURCE_STN_ILC_IBS_VERSION",
                "REF_PROF_ID", "LAST_REF_RFID", "DIST_PKT_START", "PKT_DIR", "PACKET_DATA_TYPE",
                "SUB_PKT_TBL", "LOCO_SPECIFIC_MAC_CODE"
        };
    }

    @Override protected String extraJoin() {
        return " LEFT JOIN " + MA_TABLE + " x"
                + "   ON x.ID = TO_NUMBER(p.PACKET_DATA_ID)"
                + "  AND p.SUB_PKT_TBL = '" + MA_SUB_PKT_TBL + "'";
    }

    @Override protected String[] extraColumns() {
        return new String[] {
                "SUB_PKT_TYPE", "SUB_PKT_LENGTH_MA", "FRAME_OFFSET", "DEST_LOCO_SOS",
                "TRAIN_SECTION_TYPE", "CUR_SIG_INFO", "CUR_SIG_ASP", "NEXT_SIG_ASPECT",
                "APPR_SIG_DIST", "AUTHORITY_TYPE", "AUTHORIZED_SPEED", "MA_W_R_T_SIG",
                "REQ_SHORTEN_MA", "NEW_MA", "TRN_LEN_INFO_STS", "TRN_LEN_INFO_TYPE",
                "REF_FRAME_NUM_TLM", "REF_OFFSET_INT_TLM", "NEXT_STN_COMM", "APPR_STN_ILC_IBS_ID"
        };
    }
}
