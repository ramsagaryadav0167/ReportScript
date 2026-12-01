import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.*;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for {@link DataPurge}: real SQL against an in-memory H2
 * database in Oracle compatibility mode (ROWNUM, SYSDATE, aliased DELETE).
 *
 * The one H2 gap: it cannot type "SYSDATE - ?" with an unbound parameter, so
 * {@link #h2Compat} rewrites it to "SYSDATE - CAST(? AS INTEGER)". The SQL
 * DataPurge produces is otherwise executed exactly as written.
 *
 * MT_17_EVENT has a real FK to MSG_TYPE_17, so deleting a parent before its
 * children fails here just as it would on Oracle.
 *
 * Not covered here (needs real Oracle): ORA-specific error codes, UNDO/locking
 * behaviour of large batches, execution plans.
 */
class DataPurgeIT {

    private static final String DIV = "MEDHA_BRC";
    private static final String OTHER = "MEDHA_DLI";
    private static final int DAYS = 40;
    private static final int OLD = 50;     // days ago: should be purged
    private static final int NEW = 5;      // days ago: must survive

    private Connection raw;
    private Connection con;
    private int nextId = 1;

    @BeforeEach
    void setUp() throws SQLException {
        raw = DriverManager.getConnection(
                "jdbc:h2:mem:purge" + System.nanoTime() + ";MODE=Oracle;DB_CLOSE_DELAY=-1");
        con = h2Compat(raw);
        try (Statement s = raw.createStatement()) {
            for (String t : new String[]{"MSG_TYPE_11_1", "MSG_TYPE_12"}) {
                s.execute("CREATE TABLE " + t + " (ID NUMBER PRIMARY KEY, PACKET_DATA_ID NUMBER, "
                        + "PKT_TBL VARCHAR2(40), DATE_TIME DATE, DIVISION VARCHAR2(30))");
            }
            for (String t : new String[]{"MT_11_ACCESS_AUTHORITY", "MT_11_STATION_ONBOARD",
                    "MT_11_ACCESS_REQUEST", "MT_11_ONBOARD_STATION"}) {
                s.execute("CREATE TABLE " + t + " (ID NUMBER PRIMARY KEY, PAYLOAD VARCHAR2(20))");
            }
            for (String t : new String[]{"MSG_TYPE_15", "MSG_TYPE_16", "MSG_TYPE_17",
                    "MSG_TYPE_19", "MSG_TYPE_21"}) {
                s.execute("CREATE TABLE " + t + " (ID NUMBER PRIMARY KEY, DATE_TIME DATE, DIVISION VARCHAR2(30))");
            }
            s.execute("CREATE TABLE MT_17_EVENT (ID NUMBER PRIMARY KEY, PARENT_ID NUMBER NOT NULL, "
                    + "CONSTRAINT FK_EVT_17 FOREIGN KEY (PARENT_ID) REFERENCES MSG_TYPE_17(ID))");
        }
        con.setAutoCommit(false);
    }

    @AfterEach
    void tearDown() throws SQLException {
        try (Statement s = raw.createStatement()) { s.execute("SHUTDOWN"); }
        catch (SQLException ignored) { }
    }

    // ================================================================
    // Tests
    // ================================================================

    @Test
    void purgesOnlyOldRowsOfTargetDivision_acrossAllTables() throws SQLException {
        seedEverything();

        DataPurge.Result r = run(false, 10_000, DIV);

        assertTrue(r.failures.isEmpty(), r.failures.toString());
        // Per table: old rows of DIV removed; NEW-DIV, OLD-OTHER, NEW-OTHER survive.
        // MSG_TYPE_11_1 / 12 have 2 rows per (division, age) -- one per child table.
        for (String t : new String[]{"MSG_TYPE_11_1", "MSG_TYPE_12", "MSG_TYPE_15", "MSG_TYPE_16",
                "MSG_TYPE_17", "MSG_TYPE_19", "MSG_TYPE_21"}) {
            int per = t.equals("MSG_TYPE_11_1") || t.equals("MSG_TYPE_12") ? 2 : 1;
            assertEquals(0, count(t, "DIVISION = '" + DIV + "' AND DATE_TIME < SYSDATE - 40"), t + " old DIV");
            assertEquals(per, count(t, "DIVISION = '" + DIV + "' AND DATE_TIME >= SYSDATE - 40"), t + " new DIV");
            assertEquals(2 * per, count(t, "DIVISION = '" + OTHER + "'"), t + " other division");
        }
        // Children: only the child of the old DIV parent is gone.
        for (String child : new String[]{"MT_11_ACCESS_AUTHORITY", "MT_11_STATION_ONBOARD",
                "MT_11_ACCESS_REQUEST", "MT_11_ONBOARD_STATION"}) {
            assertEquals(3, count(child, "1=1"), child);
            assertEquals(0, count(child, "PAYLOAD = 'old-" + DIV + "'"), child);
        }
        assertEquals(3, count("MT_17_EVENT", "1=1"));
        // 9 parents (2+2+1+1+1+1+1) + 5 children (4 PKT_TBL children + 1 MT_17_EVENT)
        assertEquals(14, r.grandTotal);
    }

    @Test
    void dryRun_countsMatchRealRun_andDeletesNothing() throws SQLException {
        seedEverything();
        long before = totalRows();

        DataPurge.Result dry = run(true, 10_000, DIV);
        assertEquals(before, totalRows(), "dry run must not delete");
        assertEquals(14, dry.grandTotal);

        DataPurge.Result real = run(false, 10_000, DIV);
        assertEquals(dry.grandTotal, real.grandTotal);
        assertEquals(before - 14, totalRows());
    }

    @Test
    void batching_deletesEverythingWhenRowsExceedBatchSize() throws SQLException {
        for (int i = 0; i < 25; i++) insertSimple("MSG_TYPE_15", OLD, DIV);
        for (int i = 0; i < 4; i++) insertSimple("MSG_TYPE_15", NEW, DIV);

        DataPurge.Result r = run(false, 7, DIV);    // 7+7+7+4 -> four rounds

        assertEquals(25, r.grandTotal);
        assertEquals(4, count("MSG_TYPE_15", "1=1"));
    }

    @Test
    void batching_exactMultipleOfBatchSize() throws SQLException {
        for (int i = 0; i < 10; i++) insertSimple("MSG_TYPE_19", OLD, DIV);

        DataPurge.Result r = run(false, 5, DIV);

        assertEquals(10, r.grandTotal);
        assertEquals(0, count("MSG_TYPE_19", "1=1"));
    }

    @Test
    void secondRun_isNoOp() throws SQLException {
        seedEverything();
        run(false, 10_000, DIV);
        long after = totalRows();

        DataPurge.Result again = run(false, 10_000, DIV);

        assertEquals(0, again.grandTotal);
        assertEquals(after, totalRows());
    }

    @Test
    void childIsOnlyDeletedWhenParentPktTblNamesItsTable() throws SQLException {
        // Old parent points at ID 500 in MT_11_STATION_ONBOARD. MT_11_ACCESS_AUTHORITY
        // happens to also have an ID 500 -- it belongs to someone else and must survive.
        insertChild("MT_11_STATION_ONBOARD", 500, "target");
        insertChild("MT_11_ACCESS_AUTHORITY", 500, "bystander");
        insertPktParent("MSG_TYPE_11_1", 500, "MT_11_STATION_ONBOARD", OLD, DIV);

        run(false, 10_000, DIV);

        assertEquals(0, count("MT_11_STATION_ONBOARD", "ID = 500"));
        assertEquals(1, count("MT_11_ACCESS_AUTHORITY", "ID = 500"));
    }

    @Test
    void multipleDivisions_eachPurged() throws SQLException {
        seedEverything();

        DataPurge.Result r = run(false, 10_000, DIV, OTHER);

        assertTrue(r.failures.isEmpty());
        assertEquals(28, r.grandTotal);
        assertEquals(0, count("MSG_TYPE_15", "DATE_TIME < SYSDATE - 40"));
        assertEquals(2, count("MSG_TYPE_15", "1=1"));
    }

    @Test
    void wrongOrder_failsOnFk_rollsBack_andSkipsRestOfDivision() throws SQLException {
        long parent = insertSimple("MSG_TYPE_17", OLD, DIV);
        insertEvent(parent);
        insertSimple("MSG_TYPE_19", OLD, DIV);
        insertSimple("MSG_TYPE_19", OLD, OTHER);
        con.commit();   // seed must survive the rollback that follows the FK error

        // Parent BEFORE child: FK violation on MSG_TYPE_17.
        List<DataPurge.Step> badOrder = Arrays.asList(
                DataPurge.parent("MSG_TYPE_17"),
                DataPurge.parent("MSG_TYPE_19"));

        DataPurge.Result r = new DataPurge.Result();
        DataPurge.run(con, new String[]{DIV, OTHER}, badOrder, false, DAYS, 10_000, r);

        assertEquals(1, r.failures.size());
        assertTrue(r.failures.get(0).startsWith(DIV + " / MSG_TYPE_17 -> "), r.failures.get(0));
        assertEquals(1, count("MSG_TYPE_17", "1=1"), "parent rolled back");
        assertEquals(1, count("MT_17_EVENT", "1=1"));
        assertEquals(1, count("MSG_TYPE_19", "DIVISION = '" + DIV + "'"), "rest of DIV skipped");
        assertEquals(0, count("MSG_TYPE_19", "DIVISION = '" + OTHER + "'"), "next division still ran");
    }

    @Test
    void retentionBoundary_rowsNewerThanCutoffSurvive() throws SQLException {
        insertSimple("MSG_TYPE_21", DAYS + 1, DIV);
        insertSimple("MSG_TYPE_21", DAYS - 1, DIV);

        run(false, 10_000, DIV);

        assertEquals(1, count("MSG_TYPE_21", "1=1"));
        assertEquals(0, count("MSG_TYPE_21", "DATE_TIME < SYSDATE - 40"));
    }

    // ================================================================
    // Helpers
    // ================================================================

    private DataPurge.Result run(boolean dry, int batch, String... divisions) throws SQLException {
        DataPurge.Result r = new DataPurge.Result();
        DataPurge.run(con, divisions, DataPurge.buildSteps(), dry, DAYS, batch, r);
        return r;
    }

    /** Per table: OLD+DIV, NEW+DIV, OLD+OTHER, NEW+OTHER, each parent with its own child. */
    private void seedEverything() throws SQLException {
        String[][] pkt = {
                {"MSG_TYPE_11_1", "MT_11_ACCESS_AUTHORITY"},
                {"MSG_TYPE_11_1", "MT_11_STATION_ONBOARD"},
                {"MSG_TYPE_12", "MT_11_ACCESS_REQUEST"},
                {"MSG_TYPE_12", "MT_11_ONBOARD_STATION"},
        };
        for (String div : new String[]{DIV, OTHER}) {
            for (int age : new int[]{OLD, NEW}) {
                String tag = (age == OLD ? "old-" : "new-") + div;
                // MSG_TYPE_11_1 and MSG_TYPE_12 each get one parent row per child table.
                for (String[] pc : pkt) {
                    long childId = nextId++;
                    insertChild(pc[1], childId, tag);
                    insertPktParent(pc[0], childId, pc[1], age, div);
                }
                for (String t : new String[]{"MSG_TYPE_15", "MSG_TYPE_16", "MSG_TYPE_19", "MSG_TYPE_21"}) {
                    insertSimple(t, age, div);
                }
                insertEvent(insertSimple("MSG_TYPE_17", age, div));
            }
        }
        con.commit();
    }

    private long insertSimple(String table, int daysAgo, String div) throws SQLException {
        long id = nextId++;
        try (PreparedStatement ps = raw.prepareStatement(
                "INSERT INTO " + table + " (ID, DATE_TIME, DIVISION) VALUES (?, SYSDATE - CAST(? AS INTEGER), ?)")) {
            ps.setLong(1, id);
            ps.setInt(2, daysAgo);
            ps.setString(3, div);
            ps.executeUpdate();
        }
        return id;
    }

    private void insertPktParent(String table, long childId, String pktTbl, int daysAgo, String div)
            throws SQLException {
        try (PreparedStatement ps = raw.prepareStatement("INSERT INTO " + table
                + " (ID, PACKET_DATA_ID, PKT_TBL, DATE_TIME, DIVISION) VALUES (?, ?, ?, SYSDATE - CAST(? AS INTEGER), ?)")) {
            ps.setLong(1, nextId++);
            ps.setLong(2, childId);
            ps.setString(3, pktTbl);
            ps.setInt(4, daysAgo);
            ps.setString(5, div);
            ps.executeUpdate();
        }
    }

    private void insertChild(String table, long id, String payload) throws SQLException {
        try (PreparedStatement ps = raw.prepareStatement("INSERT INTO " + table + " (ID, PAYLOAD) VALUES (?, ?)")) {
            ps.setLong(1, id);
            ps.setString(2, payload);
            ps.executeUpdate();
        }
    }

    private void insertEvent(long parentId) throws SQLException {
        try (PreparedStatement ps = raw.prepareStatement("INSERT INTO MT_17_EVENT (ID, PARENT_ID) VALUES (?, ?)")) {
            ps.setLong(1, nextId++);
            ps.setLong(2, parentId);
            ps.executeUpdate();
        }
    }

    private long count(String table, String where) throws SQLException {
        try (Statement s = raw.createStatement();
             ResultSet rs = s.executeQuery("SELECT COUNT(*) FROM " + table + " WHERE " + where)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private long totalRows() throws SQLException {
        long n = 0;
        for (String t : new String[]{"MSG_TYPE_11_1", "MSG_TYPE_12", "MSG_TYPE_15", "MSG_TYPE_16",
                "MSG_TYPE_17", "MSG_TYPE_19", "MSG_TYPE_21", "MT_11_ACCESS_AUTHORITY",
                "MT_11_STATION_ONBOARD", "MT_11_ACCESS_REQUEST", "MT_11_ONBOARD_STATION", "MT_17_EVENT"}) {
            n += count(t, "1=1");
        }
        return n;
    }

    /** Wraps the H2 connection so "SYSDATE - ?" gets an explicit type H2 can resolve. */
    private static Connection h2Compat(Connection real) {
        return (Connection) Proxy.newProxyInstance(DataPurgeIT.class.getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, m, args) -> {
                    if (m.getName().equals("prepareStatement") && args != null && args[0] instanceof String) {
                        args[0] = ((String) args[0]).replace("SYSDATE - ?", "SYSDATE - CAST(? AS INTEGER)");
                    }
                    try {
                        return m.invoke(real, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }
}
