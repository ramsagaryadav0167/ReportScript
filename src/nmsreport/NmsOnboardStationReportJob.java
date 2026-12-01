package nmsreport;

/** MSG_TYPE_12 + MT_11_ONBOARD_STATION -> RPT_NMS_ONBOARD_STATION */
public class NmsOnboardStationReportJob extends NmsPacketReportJob {

    @Override public String name()  { return "onboard_station"; }
    @Override public String table() { return "REPORT_NMS_ONBOARD_STATION"; }

    @Override protected String parentTable()       { return "MSG_TYPE_12"; }
    @Override protected String packetTable()       { return "MT_11_ONBOARD_STATION"; }
    @Override protected String activeRadioColumn() { return "ONBOARD_ACTIVE_RADIO"; }

    @Override protected String[] packetColumns() {
        return new String[] {
            "SOURCE_LOCO_ID", "FRAME_NUM", "SOURCE_LOCO_VERSION", "ABS_LOCO_LOC",
            "L_DOUBTOVER", "L_DOUBTUNDER", "TRAIN_INT", "TRAIN_LENGTH", "TRAIN_SPEED",
            "MOVEMENT_DIR", "EMERGENCY_STATUS", "LOCO_MODE", "LAST_RFID_TAG", "TAG_DUP",
            "TAG_LINK_INFO", "TIN", "BRAKE_APPLIED", "NEW_MA_REPLY", "LAST_REF_PROFILE_NUM",
            "SIG_OV", "INFO_ACK", "LOCO_HEALTH_STATUS"
        };
    }
}