import db.DbConnect;

import java.sql.*;
import java.text.SimpleDateFormat;
import java.util.*;

/**
 * Purges data older than N days (default 40) from packet tables
 * 11, 12, 15, 16, 17, 19, 21 (+ exceptional type 14), division by division.
 *
 * Child/detail tables are deleted BEFORE their parent MSG_TYPE table,
 * otherwise the parent rows (holding PACKET_DATA_ID / ID) would be gone
 * and the child rows would be orphaned.
 *
 * Deletes run in batches (ROWNUM limit) with a commit after each batch so
 * large purges do not exhaust UNDO space or hold long locks.
 *
 * Connection: uses DbConnect.newConnection() -- an ordinary pooled
 * connection that this class commits and closes itself. Do NOT use
 * DbConnect.getConnection() here: it needs beginBatch() and returns a
 * guarded proxy on which commit()/rollback()/close() are ignored.
 *
 * Usage (purge job only needs 1 connection, so shrink the pool):
 *   java -Dnms.dbPoolSize=2 -Dnms.dbMinIdle=1 -Dnms.dbLeakMs=0 -cp <classpath> DataPurge --dry-run
 *   java -Dnms.dbPoolSize=2 -Dnms.dbMinIdle=1 -Dnms.dbLeakMs=0 -cp <classpath> DataPurge
 */
public class DataPurge {

    // ---------------- Configuration ----------------
    private static final int RETENTION_DAYS = 35;
    private static final int BATCH_SIZE = 10000;

    /** Original MSG_TYPE_EXCEPTIONAL query had no date filter (deletes ALL type-14 rows).
     *  Set to true to delete only type-14 rows older than RETENTION_DAYS. */
    private static final boolean EXCEPTIONAL_APPLY_DATE_FILTER = false;

    private static final String[] DIVISIONS = {
            /*"HBL_AGRA",*/ "HBL_ASN"/*,"HBL_BRC",  "HBL_DDU", "HBL_HWH", "HBL_KOTA", "HBL_NCR_A",
            "KARNEX_PRYJ",
            "MEDHA_BCT", "MEDHA_BRC","MEDHA_DLI", "MEDHA_HYB", "MEDHA_KIZ_DHD","MEDHA_RTM", "MEDHA_SC"*/
    };

    // ---------------- Step definition ----------------
    /** One purge step: a table plus a WHERE clause. Params bound in order: [days], division.
     *  Package-private (like the helpers below) so DataPurgeTest / DataPurgeIT can reach it. */
    static class Step {
        final String label;
        final String table;
        final String where;
        final boolean usesDays;

        Step(String label, String table, String where, boolean usesDays) {
            this.label = label;
            this.table = table;
            this.where = where;
            this.usesDays = usesDays;
        }

        String deleteSql() { return "DELETE FROM " + table + " WHERE " + where + " AND ROWNUM <= ?"; }
        String countSql()  { return "SELECT COUNT(*) FROM " + table + " WHERE " + where; }
    }

    private static final String OLD_AND_DIV = "m.DATE_TIME < SYSDATE - ? AND m.DIVISION = ?";

    /** Child rows linked via MSG_TYPE_x.PACKET_DATA_ID = child.ID and PKT_TBL = child table name. */
    static Step childByPktTbl(String parent, String child) {
        String where = "ID IN (SELECT m.PACKET_DATA_ID FROM " + parent + " m "
                + "WHERE m.PKT_TBL = '" + child + "' AND " + OLD_AND_DIV + ")";
        return new Step(child + " (via " + parent + ")", child, where, true);
    }

    /** Parent table rows older than N days. */
    static Step parent(String table) {
        return new Step(table, table + " m", OLD_AND_DIV, true);
    }

    static List<Step> buildSteps() {
        List<Step> s = new ArrayList<>();

        // ---- Packet 11: children first, then parent ----
        /*s.add(childByPktTbl("MSG_TYPE_11_1", "MT_11_ACCESS_AUTHORITY"));
        s.add(childByPktTbl("MSG_TYPE_11_1", "MT_11_STATION_ONBOARD"));
        s.add(parent("MSG_TYPE_11_1"));*/

        // ---- Packet 12 ----
        s.add(childByPktTbl("MSG_TYPE_12", "MT_11_ACCESS_REQUEST"));
        s.add(childByPktTbl("MSG_TYPE_12", "MT_11_ONBOARD_STATION"));
        s.add(parent("MSG_TYPE_12"));

        // ---- Packet 15, 16 ----
       /* s.add(parent("MSG_TYPE_15"));
        s.add(parent("MSG_TYPE_16"));*/

        // ---- Packet 17: MT_17_EVENT.PARENT_ID -> MSG_TYPE_17.ID ----
       /* s.add(new Step("MT_17_EVENT (via MSG_TYPE_17)", "MT_17_EVENT",
                "PARENT_ID IN (SELECT m.ID FROM MSG_TYPE_17 m WHERE " + OLD_AND_DIV + ")", true));
        s.add(parent("MSG_TYPE_17"));

        // ---- Packet 19, 21 ----
        s.add(parent("MSG_TYPE_19"));
        s.add(parent("MSG_TYPE_21"));*/

        // ---- Exceptional type 14 ----
        /*if (EXCEPTIONAL_APPLY_DATE_FILTER) {
            s.add(new Step("MSG_TYPE_EXCEPTIONAL (14)", "MSG_TYPE_EXCEPTIONAL m",
                    "m.MSG_TYPE_EXCEPTIONAL = '14' AND " + OLD_AND_DIV, true));
        } else {
            s.add(new Step("MSG_TYPE_EXCEPTIONAL (14)", "MSG_TYPE_EXCEPTIONAL m",
                    "m.MESSAGE_TYPE = '14' AND m.DIVISION = ?", false));
        }*/
        return s;
    }

    // ---------------- Main ----------------
    public static void main(String[] args) {
        boolean dryRun = args.length > 0 && args[0].equalsIgnoreCase("--dry-run");

        // Purge-job pool settings. Must run BEFORE DbConnect is first touched,
        // because DbConnect reads these into static finals at class load.
        // A -D on the command line still wins.
        setDefault("nms.dbLeakMs", "0");      // we hold one connection for the whole run on purpose
        setDefault("nms.dbPoolSize", "2");    // job needs 1 connection, not 40
        setDefault("nms.dbMinIdle", "1");

        Result result = new Result();
        int exitCode = 0;

        log("=== Data purge started | retention=" + RETENTION_DAYS + " days | mode="
                + (dryRun ? "DRY-RUN (count only)" : "DELETE") + " ===");

        try {
            DbConnect.init();   // fail fast with a readable error if DB config is wrong

            // newConnection(): plain pooled connection, NOT the guarded batch proxy.
            // We own commit/rollback; try-with-resources returns it to the pool.
            try (Connection con = DbConnect.newConnection()) {
                con.setAutoCommit(false);
                run(con, DIVISIONS, buildSteps(), dryRun, RETENTION_DAYS, BATCH_SIZE, result);
            }
        } catch (Exception e) {
            // covers SQLException and IllegalStateException from DbConnect.init()
            log("Connection error: " + e.getMessage());
            exitCode = 2;
        } finally {
            DbConnect.shutdown();
        }

        log(String.format("=== Finished | grand total %s: %,d ===",
                dryRun ? "to delete" : "deleted", result.grandTotal));
        if (!result.failures.isEmpty()) {
            log("Failures (" + result.failures.size() + "):");
            for (String f : result.failures) log("  " + f);
            if (exitCode == 0) exitCode = 3;
        }
        System.exit(exitCode);
    }

    // ---------------- Core loop ----------------
    /** Running totals; filled in as run() goes, so main() still has partial
     *  numbers if run() throws on a fatal connection error. */
    static final class Result {
        long grandTotal;
        final List<String> failures = new ArrayList<>();
    }

    /**
     * Runs every step for every division on {@code con} (autoCommit must be off).
     * A non-fatal SQLException rolls back, is recorded in {@code result.failures},
     * and skips the rest of that division. A fatal one (dead connection) is rethrown.
     */
    static void run(Connection con, String[] divisions, List<Step> steps, boolean dryRun,
                    int days, int batchSize, Result result) throws SQLException {
        for (String division : divisions) {
            log("---- Division: " + division + " ----");
            long divTotal = 0;

            for (Step step : steps) {
                try {
                    long n = dryRun ? count(con, step, division, days)
                                    : purge(con, step, division, days, batchSize);
                    divTotal += n;
                    log(String.format("  %-45s %s %,d", step.label,
                            dryRun ? "would delete" : "deleted", n));
                } catch (SQLException e) {
                    safeRollback(con);
                    String msg = division + " / " + step.label + " -> " + e.getMessage();
                    result.failures.add(msg);
                    log("  ERROR " + msg);
                    if (DbConnect.isFatal(e)) {
                        result.grandTotal += divTotal;
                        throw e;   // connection is dead -- stop the whole job
                    }
                    // Skip remaining steps of this division so parents aren't
                    // deleted while their child rows failed.
                    break;
                }
            }
            result.grandTotal += divTotal;
            log(String.format("  Division total: %,d", divTotal));
        }
    }

    // ---------------- Helpers ----------------
    static int bindCommon(PreparedStatement ps, Step step, String division, int days) throws SQLException {
        int i = 1;
        if (step.usesDays) ps.setInt(i++, days);
        ps.setString(i++, division);
        return i;
    }

    /** Delete in batches, committing after each batch. Returns total rows deleted. */
    static long purge(Connection con, Step step, String division, int days, int batchSize)
            throws SQLException {
        long total = 0;
        try (PreparedStatement ps = con.prepareStatement(step.deleteSql())) {
            while (true) {
                int idx = bindCommon(ps, step, division, days);
                ps.setInt(idx, batchSize);
                int n = ps.executeUpdate();
                con.commit();
                total += n;
                if (n < batchSize) break;
            }
        }
        return total;
    }

    static long count(Connection con, Step step, String division, int days) throws SQLException {
        try (PreparedStatement ps = con.prepareStatement(step.countSql())) {
            bindCommon(ps, step, division, days);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0;
            }
        }
    }

    private static void setDefault(String key, String value) {
        if (System.getProperty(key) == null) System.setProperty(key, value);
    }

    private static void safeRollback(Connection con) {
        try { con.rollback(); } catch (SQLException ignored) { }
    }

    private static void log(String msg) {
        String ts = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new java.util.Date());
        System.out.println("[" + ts + "] " + msg);
    }
}