package report;

import java.sql.Timestamp;
import java.time.LocalDate;

/** What one task works on: one job, one division, one day. */
public record JobContext(String job, String division, LocalDate day, int queryTimeoutSec) {

    /** Start of the day (inclusive). */
    public Timestamp from() {
        return Timestamp.valueOf(day.atStartOfDay());
    }

    /** Start of the next day (exclusive). */
    public Timestamp to() {
        return Timestamp.valueOf(day.plusDays(1).atStartOfDay());
    }

    /** Logs to Log.APP with a "job division day" prefix. */
    public void log(String fmt, Object... args) {
        Log.APP.info(prefix() + String.format(fmt, args));
    }

    public void warn(String fmt, Object... args) {
        Log.APP.warn(prefix() + String.format(fmt, args));
    }

    private String prefix() {
        return String.format("%-10s %-12s %s  ", job, division, day);
    }
}
