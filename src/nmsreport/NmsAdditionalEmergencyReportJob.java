package nmsreport;

/** MSG_TYPE_11_1 + MT_11_ADDITONAL_EMERGENCY -> RPT_NMS_ADDL_EMERGENCY */
public class NmsAdditionalEmergencyReportJob extends NmsPacketReportJob {

    @Override public String name()  { return "addl_emergency"; }
    @Override public String table() { return "REPORT_NMS_ADDL_EMERGENCY"; }

    @Override protected String parentTable()       { return "MSG_TYPE_11_1"; }
    /** Source table name is spelled ADDITONAL. */
    @Override protected String packetTable()       { return "MT_11_ADDITONAL_EMERGENCY"; }
    @Override protected String activeRadioColumn() { return "STATION_ACTIVE_RADIO"; }

    @Override protected String[] packetColumns() {
        return new String[] {
            "FRAME_NUM", "SOURCE_STN_ILC_IBS_ID", "SOURCE_STN_ILC_IBS_VERSION",
            "STN_ILC_IBS_LOC", "GEN_SOS_CALL"
        };
    }
}