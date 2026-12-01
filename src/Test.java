import report.*;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class Test {
    private static final int DEFAULT_THREADS     = 4;
    private static final int DEFAULT_DAYS        = 2;
    private static final int DEFAULT_TIMEOUT_SEC = 1800;

    /** Every job Main can run, by command-line name. Add new jobs here. */
    private static final Map<String, ReportJob> JOBS = new LinkedHashMap<>();
    static {
        for (ReportJob j : new ReportJob[]{
                new CollisionReportJob(),
                new ReportEbLoader(),
                new ReportFSBLoader(),
                new ReportTagMissingLoader()}) {
            JOBS.put(j.name(), j);
        }
    }
    public static void main(String[] args) {
        int threads = DEFAULT_THREADS;
        int days = DEFAULT_DAYS;
        int timeoutSec = DEFAULT_TIMEOUT_SEC;
        boolean pingOnly = false;
        LocalDate first, last;
        List<String> dates = new ArrayList<>();
        List<String> jobNames = new ArrayList<>(JOBS.keySet());

        try {
            for (String a : args) {
                if (a.startsWith("--threads="))   threads    = Integer.parseInt(a.substring(10));
                else if (a.startsWith("--days="))      days       = Integer.parseInt(a.substring(7));
                else if (a.startsWith("--timeout="))   timeoutSec = Integer.parseInt(a.substring(10));
                else if (a.equals("--ping"))           pingOnly   = true;
                else if (a.matches("--[\\w-]+\\.[\\w.-]+(=.*)?")) {
                    // Spring-style property (e.g. --server.port=3356) copied from another
                    // service's unit file. Not used here: warn and carry on.
                    System.err.println("WARNING: ignoring option " + a + " (not used by this program)");
                }
                else if (a.startsWith("--"))           throw new IllegalArgumentException("unknown option " + a);
                else                                   dates.add(a);
            }
            for (String j : jobNames) {
                if (!JOBS.containsKey(j)) {
                    throw new IllegalArgumentException("unknown job '" + j + "', jobs are " + JOBS.keySet());
                }
            }
            if (threads < 1) throw new IllegalArgumentException("--threads must be >= 1");
            if (days < 1)    throw new IllegalArgumentException("--days must be >= 1");
            if (dates.size() > 2) throw new IllegalArgumentException("at most two dates: FROM TO");

            if (dates.isEmpty()) {
                last  = LocalDate.now().minusDays(1);
                first = LocalDate.now().minusDays(days);
            } else {
                first = LocalDate.parse(dates.get(0));
                last  = dates.size() == 2 ? LocalDate.parse(dates.get(1)) : first;
            }
            if (last.isBefore(first)) throw new IllegalArgumentException("TO date is before FROM date");
        } catch (RuntimeException e) {
            System.err.println("ERROR: " + e.getMessage());
            usage();
            System.exit(2);
            return;
        }
    }

    private static void usage() {
        System.err.println("""
            Usage: java Main [FROM [TO]] [--jobs=collision,eb,fsb,tagmissing]
                             [--divisions=A,B] [--threads=4] [--days=10] [--timeout=1800] [--ping]
              no dates   -> last N full days (default 10)
              FROM       -> that one day (yyyy-MM-dd)
              FROM TO    -> range, both days inclusive
            DB: -Dnms.db.url=... -Dnms.db.user=... -Dnms.db.password=...""");
    }
}
