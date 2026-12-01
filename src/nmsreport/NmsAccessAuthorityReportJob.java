package nmsreport;

/** MSG_TYPE_11_1 + MT_11_ACCESS_AUTHORITY -> RPT_NMS_ACCESS_AUTHORITY */
public class NmsAccessAuthorityReportJob extends NmsPacketReportJob {

    @Override public String name()  { return "access_authority"; }
    @Override public String table() { return "REPORT_NMS_ACCESS_AUTHORITY"; }

    @Override protected String parentTable()       { return "MSG_TYPE_11_1"; }
    @Override protected String packetTable()       { return "MT_11_ACCESS_AUTHORITY"; }
    @Override protected String activeRadioColumn() { return "STATION_ACTIVE_RADIO"; }

    @Override protected String[] packetColumns() {
        return new String[] {
            "DEST_LOCO_ID", "FRAME_NUM", "SOURCE_STN_ILC_IBS_ID", "SOURCE_STN_ILC_IBS_VERSION",
            "STN_ILC_IBS_LOC", "ALLOTTED_UPLINK_FREQ", "ALLOTTED_DOWNLINK_FREQ",
            "ALLOTTED_TDMA_TIMESLOT", "STN_RND_NUM_RS", "STN_TDMA", "MAC_CODE"
        };
    }
}