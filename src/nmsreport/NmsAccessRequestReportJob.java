package nmsreport;

/** MSG_TYPE_12 + MT_11_ACCESS_REQUEST -> RPT_NMS_ACCESS_REQUEST */
public class NmsAccessRequestReportJob extends NmsPacketReportJob {

    @Override public String name()  { return "access_request"; }
    @Override public String table() { return "REPORT_NMS_ACCESS_REQUEST"; }

    @Override protected String parentTable()       { return "MSG_TYPE_12"; }
    @Override protected String packetTable()       { return "MT_11_ACCESS_REQUEST"; }
    @Override protected String activeRadioColumn() { return "ONBOARD_ACTIVE_RADIO"; }

    @Override protected String[] packetColumns() {
        return new String[] {
            "SOURCE_LOCO_ID", "FRAME_NUM", "SOURCE_LOCO_VERSION", "ABS_LOCO_LOC",
            "TRAIN_LENGTH", "TRAIN_SPEED", "MOVEMENT_DIR", "EMERGENCY_STATUS", "LOCO_MODE",
            "APPROACHING_STATION_ID", "LAST_RFID_TAG", "TIN", "LONGITUDE", "LATITUDE",
            "LOCO_RND_NUM_RL"
        };
    }
}