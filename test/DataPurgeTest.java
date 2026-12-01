import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import java.sql.*;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for {@link DataPurge}. No database: JDBC objects are Mockito mocks.
 */
class DataPurgeTest {

    // ================================================================
    // Step SQL
    // ================================================================
    @Nested
    class StepSql {

        @Test
        void parentStep_deleteSql_isBatchLimitedByRownum() {
            DataPurge.Step s = DataPurge.parent("MSG_TYPE_15");
            assertEquals("DELETE FROM MSG_TYPE_15 m WHERE m.DATE_TIME < SYSDATE - ? AND m.DIVISION = ? AND ROWNUM <= ?",
                    s.deleteSql());
            assertEquals("SELECT COUNT(*) FROM MSG_TYPE_15 m WHERE m.DATE_TIME < SYSDATE - ? AND m.DIVISION = ?",
                    s.countSql());
            assertTrue(s.usesDays);
            assertEquals("MSG_TYPE_15", s.label);
        }

        @Test
        void childStep_selectsIdsFromParentFilteredByPktTbl() {
            DataPurge.Step s = DataPurge.childByPktTbl("MSG_TYPE_12", "MT_11_ACCESS_REQUEST");
            assertEquals("MT_11_ACCESS_REQUEST", s.table);
            assertEquals("MT_11_ACCESS_REQUEST (via MSG_TYPE_12)", s.label);
            assertEquals("ID IN (SELECT m.PACKET_DATA_ID FROM MSG_TYPE_12 m "
                            + "WHERE m.PKT_TBL = 'MT_11_ACCESS_REQUEST' AND m.DATE_TIME < SYSDATE - ? AND m.DIVISION = ?)",
                    s.where);
            assertTrue(s.deleteSql().endsWith(" AND ROWNUM <= ?"));
        }
    }

    // ================================================================
    // buildSteps(): ordering is the safety property
    // ================================================================
    @Nested
    class BuildSteps {

        private final List<DataPurge.Step> steps = DataPurge.buildSteps();

        private int indexOfTable(String table) {
            for (int i = 0; i < steps.size(); i++) {
                String t = steps.get(i).table;
                if (t.equals(table) || t.equals(table + " m")) return i;
            }
            fail("no step for table " + table);
            return -1;
        }

        @Test
        void coversAllExpectedTables_inExpectedOrder() {
            List<String> labels = new ArrayList<>();
            for (DataPurge.Step s : steps) labels.add(s.label);
            assertEquals(Arrays.asList(
                    "MT_11_ACCESS_AUTHORITY (via MSG_TYPE_11_1)",
                    "MT_11_STATION_ONBOARD (via MSG_TYPE_11_1)",
                    "MSG_TYPE_11_1",
                    "MT_11_ACCESS_REQUEST (via MSG_TYPE_12)",
                    "MT_11_ONBOARD_STATION (via MSG_TYPE_12)",
                    "MSG_TYPE_12",
                    "MSG_TYPE_15",
                    "MSG_TYPE_16",
                    "MT_17_EVENT (via MSG_TYPE_17)",
                    "MSG_TYPE_17",
                    "MSG_TYPE_19",
                    "MSG_TYPE_21"), labels);
        }

        @Test
        void everyChildIsDeletedBeforeItsParent() {
            String[][] childParent = {
                    {"MT_11_ACCESS_AUTHORITY", "MSG_TYPE_11_1"},
                    {"MT_11_STATION_ONBOARD", "MSG_TYPE_11_1"},
                    {"MT_11_ACCESS_REQUEST", "MSG_TYPE_12"},
                    {"MT_11_ONBOARD_STATION", "MSG_TYPE_12"},
                    {"MT_17_EVENT", "MSG_TYPE_17"},
            };
            for (String[] cp : childParent) {
                assertTrue(indexOfTable(cp[0]) < indexOfTable(cp[1]),
                        cp[0] + " must be purged before " + cp[1]);
            }
        }

        @Test
        void everyStepIsDateAndDivisionFiltered() {
            for (DataPurge.Step s : steps) {
                assertTrue(s.usesDays, s.label + " should bind retention days");
                assertTrue(s.where.contains("m.DATE_TIME < SYSDATE - ?"), s.label);
                assertTrue(s.where.contains("m.DIVISION = ?"), s.label);
            }
        }
    }

    // ================================================================
    // JDBC helpers
    // ================================================================
    @Nested
    class Helpers {

        private Connection con;
        private PreparedStatement ps;

        @BeforeEach
        void setUp() throws SQLException {
            con = mock(Connection.class);
            ps = mock(PreparedStatement.class);
            when(con.prepareStatement(anyString())).thenReturn(ps);
        }

        @Test
        void bindCommon_withDays_bindsDaysThenDivision() throws SQLException {
            int next = DataPurge.bindCommon(ps, DataPurge.parent("T"), "DIV", 40);
            InOrder o = inOrder(ps);
            o.verify(ps).setInt(1, 40);
            o.verify(ps).setString(2, "DIV");
            assertEquals(3, next);
        }

        @Test
        void bindCommon_withoutDays_bindsOnlyDivision() throws SQLException {
            DataPurge.Step noDays = new DataPurge.Step("x", "T m", "m.DIVISION = ?", false);
            int next = DataPurge.bindCommon(ps, noDays, "DIV", 40);
            verify(ps).setString(1, "DIV");
            verify(ps, never()).setInt(anyInt(), anyInt());
            assertEquals(2, next);
        }

        @Test
        void purge_loopsUntilShortBatch_commitsEachBatch() throws SQLException {
            when(ps.executeUpdate()).thenReturn(3, 3, 1);

            long total = DataPurge.purge(con, DataPurge.parent("T"), "DIV", 40, 3);

            assertEquals(7, total);
            verify(ps, times(3)).executeUpdate();
            verify(con, times(3)).commit();
            verify(ps, times(3)).setInt(3, 3);     // ROWNUM limit bound every iteration
            verify(ps).close();
        }

        @Test
        void purge_exactMultipleOfBatch_needsOneEmptyRoundToStop() throws SQLException {
            when(ps.executeUpdate()).thenReturn(5, 0);

            assertEquals(5, DataPurge.purge(con, DataPurge.parent("T"), "DIV", 40, 5));
            verify(ps, times(2)).executeUpdate();
        }

        @Test
        void purge_nothingToDelete_singleRound() throws SQLException {
            when(ps.executeUpdate()).thenReturn(0);

            assertEquals(0, DataPurge.purge(con, DataPurge.parent("T"), "DIV", 40, 100));
            verify(ps, times(1)).executeUpdate();
            verify(con, times(1)).commit();
        }

        @Test
        void purge_failureMidway_propagates_andClosesStatement() throws SQLException {
            when(ps.executeUpdate()).thenReturn(10).thenThrow(new SQLException("ORA-00060 deadlock"));

            assertThrows(SQLException.class,
                    () -> DataPurge.purge(con, DataPurge.parent("T"), "DIV", 40, 10));
            verify(con, times(1)).commit();        // first batch already committed
            verify(ps).close();
        }

        @Test
        void count_returnsFirstColumn() throws SQLException {
            ResultSet rs = mock(ResultSet.class);
            when(ps.executeQuery()).thenReturn(rs);
            when(rs.next()).thenReturn(true);
            when(rs.getLong(1)).thenReturn(42L);

            assertEquals(42, DataPurge.count(con, DataPurge.parent("T"), "DIV", 40));
            verify(con).prepareStatement(startsWith("SELECT COUNT(*)"));
            verify(ps, never()).executeUpdate();
            verify(rs).close();
        }

        @Test
        void count_noRow_returnsZero() throws SQLException {
            ResultSet rs = mock(ResultSet.class);
            when(ps.executeQuery()).thenReturn(rs);
            when(rs.next()).thenReturn(false);

            assertEquals(0, DataPurge.count(con, DataPurge.parent("T"), "DIV", 40));
        }
    }

    // ================================================================
    // run(): division loop, error handling
    // ================================================================
    @Nested
    class Run {

        private Connection con;
        private final DataPurge.Step a = DataPurge.parent("A");
        private final DataPurge.Step b = DataPurge.parent("B");
        private final DataPurge.Step c = DataPurge.parent("C");
        private final List<DataPurge.Step> steps = Arrays.asList(a, b, c);

        /** One mock statement per SQL string, so each step can behave differently. */
        private PreparedStatement stmtFor(DataPurge.Step s, boolean dry) throws SQLException {
            PreparedStatement ps = mock(PreparedStatement.class);
            when(con.prepareStatement(dry ? s.countSql() : s.deleteSql())).thenReturn(ps);
            return ps;
        }

        @BeforeEach
        void setUp() {
            con = mock(Connection.class);
        }

        @Test
        void delete_sumsAllStepsAcrossDivisions() throws SQLException {
            when(stmtFor(a, false).executeUpdate()).thenReturn(1);
            when(stmtFor(b, false).executeUpdate()).thenReturn(2);
            when(stmtFor(c, false).executeUpdate()).thenReturn(3);

            DataPurge.Result r = new DataPurge.Result();
            DataPurge.run(con, new String[]{"D1", "D2"}, steps, false, 40, 1000, r);

            assertEquals(12, r.grandTotal);          // (1+2+3) x 2 divisions
            assertTrue(r.failures.isEmpty());
            verify(con, never()).rollback();
        }

        @Test
        void dryRun_onlyCounts_neverDeletesOrCommits() throws SQLException {
            for (DataPurge.Step s : steps) {
                ResultSet rs = mock(ResultSet.class);
                when(rs.next()).thenReturn(true);
                when(rs.getLong(1)).thenReturn(5L);
                when(stmtFor(s, true).executeQuery()).thenReturn(rs);
            }

            DataPurge.Result r = new DataPurge.Result();
            DataPurge.run(con, new String[]{"D1"}, steps, true, 40, 1000, r);

            assertEquals(15, r.grandTotal);
            verify(con, never()).prepareStatement(startsWith("DELETE"));
            verify(con, never()).commit();
        }

        @Test
        void nonFatalError_rollsBack_skipsRestOfDivision_continuesNextDivision() throws SQLException {
            when(stmtFor(a, false).executeUpdate()).thenReturn(1);
            when(stmtFor(b, false).executeUpdate())
                    .thenThrow(new SQLException("ORA-02292 child record found", "23000", 2292))
                    .thenReturn(2);
            PreparedStatement psC = stmtFor(c, false);
            when(psC.executeUpdate()).thenReturn(3);

            DataPurge.Result r = new DataPurge.Result();
            DataPurge.run(con, new String[]{"D1", "D2"}, steps, false, 40, 1000, r);

            // D1: A=1 then B fails, C skipped. D2: 1+2+3.
            assertEquals(1 + 6, r.grandTotal);
            assertEquals(1, r.failures.size());
            assertTrue(r.failures.get(0).startsWith("D1 / B -> "), r.failures.get(0));
            verify(con).rollback();
            verify(psC, times(1)).executeUpdate();   // only for D2
            verify(psC).setString(2, "D2");
            verify(psC, never()).setString(2, "D1");
        }

        @Test
        void fatalError_isRethrown_andStopsAllDivisions() throws SQLException {
            when(stmtFor(a, false).executeUpdate()).thenReturn(4);
            SQLException dead = new SQLException("IO Error", "08006", 17002);
            when(stmtFor(b, false).executeUpdate()).thenThrow(dead);
            PreparedStatement psC = stmtFor(c, false);

            DataPurge.Result r = new DataPurge.Result();
            SQLException thrown = assertThrows(SQLException.class,
                    () -> DataPurge.run(con, new String[]{"D1", "D2"}, steps, false, 40, 1000, r));

            assertSame(dead, thrown);
            assertEquals(4, r.grandTotal);           // partial total kept for the final log line
            assertEquals(1, r.failures.size());
            verify(psC, never()).executeUpdate();
        }

        @Test
        void rollbackFailure_isSwallowed() throws SQLException {
            when(stmtFor(a, false).executeUpdate()).thenThrow(new SQLException("ORA-00054 busy"));
            doThrow(new SQLException("rollback failed")).when(con).rollback();

            DataPurge.Result r = new DataPurge.Result();
            assertDoesNotThrow(() -> DataPurge.run(con, new String[]{"D1"}, steps, false, 40, 1000, r));
            assertEquals(1, r.failures.size());
        }
    }
}
