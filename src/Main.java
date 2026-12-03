import db.DbConnect;
import nmsreport.*;
import report.*;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Single entry point: runs all Kavach report jobs in parallel.
 *
 *   collision          -> SURAKSHA.REPORT_COLLISION         (CollisionReportJob)
 *   eb                 -> REPORT_EB                         (ReportEbLoader)
 *   fsb                -> REPORT_FSB                        (ReportFSBLoader)
 *   tagmissing         -> SURAKSHA.REPORT_TAG_MISSING       (ReportTagMissingLoader)
 *   loco_movement_nms  -> SURAKSHA.REPORT_LOCO_MOVEMENT_NMS (LocoMovementNmsReportJob, disabled)
 *   access_authority   -> REPORT_NMS_ACCESS_AUTHORITY       (NmsAccessAuthorityReportJob)
 *   access_request     -> REPORT_NMS_ACCESS_REQUEST         (NmsAccessRequestReportJob)
 *   addl_emergency     -> REPORT_NMS_ADDL_EMERGENCY         (NmsAdditionalEmergencyReportJob)
 *   onboard_station    -> REPORT_NMS_ONBOARD_STATION        (NmsOnboardStationReportJob)
 *   station_onboard    -> REPORT_NMS_STATION_ONBOARD        (NmsStationOnboardReportJob)
 *                         + fills Movement Authority columns, also for old rows
 *
 * Designed to be started every 3 hours (systemd timer or cron):
 *   - with no dates it processes YESTERDAY + TODAY (up to now), so every run
 *     picks up the new packets and the run after midnight still finishes
 *     the previous day;
 *   - every job only inserts rows that are not in the report table yet
 *     (NOT EXISTS / MERGE + de-duplication inside one run), so running the
 *     same day again and again never creates duplicates;
 *   - a lock file stops a second run from starting while the previous one is
 *     still working (it logs a warning and exits 0).
 *
 * Work is split into one task per (job, division, day). A fixed thread pool
 * runs the tasks; each task takes a connection from the DbConnect pool with
 * beginBatch(), and commits (or rolls back) only its own division-day.
 *
 * Program arguments:
 *   (none)                   yesterday + today  (see --days)
 *   2026-10-14               that one day
 *   2026-10-01 2026-10-10    range, both days inclusive
 *
 *   --jobs=eb,fsb            only these jobs (default: all)
 *   --divisions=A,B          only these divisions (default: all)
 *   --threads=N              parallel workers (default 4) = DB pool size
 *   --days=N                 when no dates are given: today and the N days
 *                            before it (default 1 = yesterday + today)
 *   --timeout=SEC            per-query timeout, 0 = none (default 1800)
 *   --ping                   only check the DB connection
 *
 * DB settings come from DbConnect: -Dnms.db.url, -Dnms.db.user, -Dnms.db.password.
 * Lock file: -Dnms.lockFile (default <nms.logDir>/report.lock).
 *
 * Exit code: 0 = all OK (or skipped because a run is already active),
 *            1 = some tasks failed, 2 = bad arguments / DB unreachable.
 */
public class Main {

    private static final int DEFAULT_THREADS     = 4;
    private static final int DEFAULT_DAYS        = 1;
    private static final int DEFAULT_TIMEOUT_SEC = 1800;

    /** Every job Main can run, by command-line name. Add new jobs here. */
    private static final Map<String, ReportJob> JOBS = new LinkedHashMap<>();
    static {
        for (ReportJob j : new ReportJob[]{
                new CollisionReportJob(),
                new ReportEbLoader(),
                new ReportFSBLoader(),
                new ReportTagMissingLoader(),
//                new LocoMovementNmsReportJob(),
                new NmsAccessAuthorityReportJob(),
                new NmsAccessRequestReportJob(),
                new NmsAdditionalEmergencyReportJob(),
                new NmsOnboardStationReportJob(),
                new NmsStationOnboardReportJob()
                /* new ForeignTagReportJob()*/}) {
            JOBS.put(j.name(), j);
        }
    }

    private record Result(String job, String division, LocalDate day, int rows, String error) {}

    // Held for the whole run so a second instance can't start in parallel.
    private static FileChannel lockChannel;
    private static FileLock lock;

    public static void main(String[] args) {

        // ---- 1. arguments -------------------------------------------------
        List<String> dates = new ArrayList<>();
        List<String> jobNames = new ArrayList<>(JOBS.keySet());
        List<String> divisions = Arrays.asList(ReportJob.ALL_DIVISIONS);
        int threads = DEFAULT_THREADS;
        int days = DEFAULT_DAYS;
        int timeoutSec = DEFAULT_TIMEOUT_SEC;
        boolean pingOnly = false;
        LocalDate first, last;

        try {
            for (String a : args) {
                if (a.startsWith("--jobs="))           jobNames   = csv(a.substring(7));
                else if (a.startsWith("--divisions=")) divisions  = csv(a.substring(12));
                else if (a.startsWith("--threads="))   threads    = Integer.parseInt(a.substring(10));
                else if (a.startsWith("--days="))      days       = Integer.parseInt(a.substring(7));
                else if (a.startsWith("--timeout="))   timeoutSec = Integer.parseInt(a.substring(10));
                else if (a.equals("--ping"))           pingOnly   = true;
                else if (a.equals("--help") || a.equals("-h")) { usage(); return; }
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
            if (days < 0)    throw new IllegalArgumentException("--days must be >= 0");
            if (dates.size() > 2) throw new IllegalArgumentException("at most two dates: FROM TO");

            if (dates.isEmpty()) {
                // Scheduled mode: include TODAY so every 3-hourly run loads the
                // packets that arrived since the last run, plus the previous
                // day(s) to finish whatever came in late / around midnight.
                last  = LocalDate.now();
//                first = last;
                first = last.minusDays(days);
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

        // ---- 2. settings that Log and DbConnect read when first touched ---
        // Must happen BEFORE the first Log.* or DbConnect.* call (see Log.java).
        setIfAbsent("nms.instanceId", "report");
        setIfAbsent("nms.logDir", "logs");
        setIfAbsent("nms.dbPoolSize", String.valueOf(threads)); // one connection per worker
        setIfAbsent("nms.dbLeakMs", "0");  // tasks hold a connection for minutes; not a leak
        setIfAbsent("nms.lockFile", Paths.get(System.getProperty("nms.logDir"), "report.lock").toString());

        // ---- 3. one run at a time -----------------------------------------
        if (!pingOnly && !acquireLock(System.getProperty("nms.lockFile"))) {
            Log.APP.warn("Previous run is still working (lock {} is held) - skipping this run",
                    System.getProperty("nms.lockFile"));
            Log.shutdown();
            System.exit(0);
            return;
        }

        int exit;
        try {
            // ---- 4. database: fail fast with a readable error ------------
            boolean dbOk;
            try {
                DbConnect.init();
                dbOk = true;
            } catch (RuntimeException e) {
                Log.APP.error("Cannot start: {}", e.getMessage());
                dbOk = false;
            }

            if (!dbOk) {
                exit = 2;
            } else if (pingOnly) {
                Log.APP.info("DB connection OK | {}", DbConnect.poolStats());
                exit = 0;
            } else {
                // ---- 5. run -----------------------------------------------
                exit = run(jobNames, divisions, first, last, threads, timeoutSec);
            }
        } finally {
            DbConnect.shutdown();
            releaseLock();
            Log.shutdown();          // LAST: nothing can be logged after this
        }
        System.exit(exit);
    }

    // =========================================================================
    // Parallel runner
    // =========================================================================

    private static int run(List<String> jobNames, List<String> divisions,
                           LocalDate first, LocalDate last, int threads, int timeoutSec) {

        // Order: day -> division -> job, so all jobs move forward side by side.
        List<JobContext> tasks = new ArrayList<>();
        for (LocalDate d = first; !d.isAfter(last); d = d.plusDays(1)) {
            for (String div : divisions) {
                for (String j : jobNames) {
                    tasks.add(new JobContext(j, div, d, timeoutSec));
                }
            }
        }

        Log.APP.info("START | jobs={} days={}..{} divisions={} tasks={} threads={}",
                jobNames, first, last, divisions.size(), tasks.size(), threads);
        long t0 = System.currentTimeMillis();

        AtomicInteger n = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(threads,
                r -> new Thread(r, "report-" + n.incrementAndGet()));

        // Ctrl+C / kill: stop handing out new tasks, interrupt running ones.
        Thread hook = new Thread(() -> {
            if (!pool.isTerminated()) {
                Log.APP.warn("Shutdown requested - stopping workers");
                pool.shutdownNow();
            }
        });
        Runtime.getRuntime().addShutdownHook(hook);

        List<Future<Result>> futures = new ArrayList<>();
        for (JobContext ctx : tasks) {
            futures.add(pool.submit(() -> runTask(JOBS.get(ctx.job()), ctx)));
        }
        pool.shutdown();

        List<Result> results = new ArrayList<>();
        for (int i = 0; i < futures.size(); i++) {
            JobContext ctx = tasks.get(i);
            try {
                results.add(futures.get(i).get());
            } catch (Exception e) {
                results.add(new Result(ctx.job(), ctx.division(), ctx.day(), 0, "not run: " + e));
            }
        }
        try {
            pool.awaitTermination(1, TimeUnit.MINUTES);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        try {
            Runtime.getRuntime().removeShutdownHook(hook);
        } catch (IllegalStateException ignored) {
            // JVM already shutting down
        }

        return summary(jobNames, results, System.currentTimeMillis() - t0);
    }

    /** One job for one division-day, in its own DbConnect batch transaction. */
    private static Result runTask(ReportJob job, JobContext ctx) {
        long t0 = System.currentTimeMillis();
        try {
            DbConnect.beginBatch();
            Connection conn = DbConnect.getConnection();
            int rows = job.load(conn, ctx);
            DbConnect.commitBatch();
            ctx.log("%-8s %6d row(s)  %6d ms", job.verb(), rows, System.currentTimeMillis() - t0);
            return new Result(ctx.job(), ctx.division(), ctx.day(), rows, null);
        } catch (Throwable t) {
            DbConnect.rollbackBatch();   // never throws; releases the connection
            String msg = String.valueOf(t.getMessage() == null ? t : t.getMessage()).replace('\n', ' ');
            Log.APP.error(String.format("%-10s %-12s %s  FAILED after %d ms%s: %s",
                    ctx.job(), ctx.division(), ctx.day(), System.currentTimeMillis() - t0,
                    DbConnect.isFatal(t) ? " (connection lost)" : "", msg));
            return new Result(ctx.job(), ctx.division(), ctx.day(), 0, msg);
        }
    }

    private static int summary(List<String> jobNames, List<Result> results, long ms) {
        Log.APP.info("==================== SUMMARY ====================");
        int failedTotal = 0;
        for (String j : jobNames) {
            long rows = 0;
            int ok = 0, failed = 0;
            for (Result r : results) {
                if (!r.job().equals(j)) continue;
                if (r.error() == null) { ok++; rows += r.rows(); } else failed++;
            }
            failedTotal += failed;
            Log.APP.info(String.format("%-18s  rows %8d   tasks ok %4d   failed %4d   -> %s",
                    j, rows, ok, failed, JOBS.get(j).table()));
        }
        for (Result r : results) {
            if (r.error() != null) {
                Log.APP.error(String.format("FAILED  %-18s %-12s %s  %s",
                        r.job(), r.division(), r.day(), r.error()));
            }
        }
        Log.APP.info("Done in {}s. {}", ms / 1000, failedTotal == 0
                ? "All tasks OK."
                : failedTotal + " task(s) failed - the next scheduled run retries them (safe).");
        return failedTotal == 0 ? 0 : 1;
    }

    // =========================================================================
    // Lock (one run at a time)
    // =========================================================================

    /** true = we hold the lock; false = another process holds it. */
    private static boolean acquireLock(String file) {
        try {
            Path p = Paths.get(file).toAbsolutePath();
            if (p.getParent() != null) Files.createDirectories(p.getParent());
            lockChannel = FileChannel.open(p, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            lock = lockChannel.tryLock();
            if (lock == null) {
                lockChannel.close();
                lockChannel = null;
                return false;
            }
            return true;
        } catch (OverlappingFileLockException e) {
            return false;
        } catch (IOException e) {
            // Can't create the lock file: don't block the load because of it.
            System.err.println("WARNING: cannot use lock file " + file + ": " + e.getMessage());
            return true;
        }
    }

    private static void releaseLock() {
        try {
            if (lock != null) lock.release();
            if (lockChannel != null) lockChannel.close();
        } catch (IOException ignored) {
            // the OS releases it when the JVM exits anyway
        }
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    private static void setIfAbsent(String key, String value) {
        if (System.getProperty(key) == null) System.setProperty(key, value);
    }

    private static List<String> csv(String s) {
        List<String> out = new ArrayList<>();
        for (String p : s.split(",")) {
            if (!p.isBlank()) out.add(p.trim());
        }
        if (out.isEmpty()) throw new IllegalArgumentException("empty list: '" + s + "'");
        return out;
    }

    private static void usage() {
        System.err.println("""
            Usage: java Main [FROM [TO]] [--jobs=collision,eb,fsb,tagmissing,access_authority,access_request,
                                         addl_emergency,onboard_station,station_onboard]
                             [--divisions=A,B] [--threads=4] [--days=1] [--timeout=1800] [--ping]
              no dates   -> today and the N days before it (default 1 = yesterday + today)
              FROM       -> that one day (yyyy-MM-dd)
              FROM TO    -> range, both days inclusive
            DB: -Dnms.db.url=... -Dnms.db.user=... -Dnms.db.password=...
            Lock: -Dnms.lockFile=... (default <nms.logDir>/report.lock)""");
    }
}