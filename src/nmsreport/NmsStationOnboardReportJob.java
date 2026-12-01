package nmsreport;

/** MSG_TYPE_11_1 + MT_11_STATION_ONBOARD -> RPT_NMS_STATION_ONBOARD */
public class NmsStationOnboardReportJob extends NmsPacketReportJob {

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
}