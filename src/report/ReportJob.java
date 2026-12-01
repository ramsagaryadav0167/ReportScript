package report;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * One report loader. Main runs every job for every division and day in parallel.
 *
 * Rules for implementations:
 *   - Use ONLY the connection passed in. It is the thread's DbConnect batch
 *     connection: do not close, commit or roll it back. Main does that.
 *   - Close your own statements / result sets (try-with-resources).
 *   - Be safe to re-run for the same day (skip existing rows or MERGE).
 */
public interface ReportJob {

    String[] ALL_DIVISIONS = {
            "HBL_AGRA", "HBL_ASN", "HBL_BRC", "HBL_DDU", "HBL_HWH", "HBL_KOTA",
            "KARNEX_PRYJ", "MEDHA_KIZ_DHD",
            "MEDHA_BCT", "MEDHA_BRC", "MEDHA_DLI", "MEDHA_HYB", "MEDHA_RTM", "MEDHA_SC",
            "HBL_NCR_A"
    };

    int BATCH_SIZE = 500;

    /** Name used on the command line, e.g. "eb". */
    String name();

    /** Target table, for the summary. */
    String table();

    /** Word used in the per-task log line. */
    default String verb() { return "inserted"; }

    /** Loads ctx.from() .. ctx.to() for ctx.division(). Returns rows written. */
    int load(Connection conn, JobContext ctx) throws SQLException;
}
