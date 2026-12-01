package db;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import report.Log;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;

/**
 * ================================================================
 * Oracle connection pool + thread-bound chunk transaction
 * ================================================================
 *
 * One connection per worker thread, held for the duration of one
 * NMSDecodeData chunk:
 *
 *   beginBatch()  -- check out, autoCommit=false
 *   getConnection() x N  -- same connection, every write in the chunk
 *   commitBatch() / rollbackBatch()  -- commit or roll back, then return
 *
 * ----------------------------------------------------------------
 * WHY getConnection() RETURNS A PROXY
 * ----------------------------------------------------------------
 *
 * The connection handed out by getConnection() is shared by every write
 * in the chunk. A nested repository method that does
 *
 *     try (Connection c = DbConnect.getConnection()) { ... }
 *
 * closes it. Hikari then swaps the delegate for ClosedConnection, and
 * from that instant every later call on that thread -- prepareStatement,
 * commit, even rollback -- throws
 *
 *     java.sql.SQLException: Connection is closed
 *
 * without touching the network. The nested call itself SUCCEEDS, so
 * nothing throws at the scene of the crime: the stack trace you get
 * points at whatever ran next, usually the chunk's own commit, and the
 * actual culprit never appears in it.
 *
 * The guard makes close(), commit(), rollback() and setAutoCommit() on
 * the chunk connection into no-ops that log the offending caller's
 * stack. Reflection costs a few hundred nanoseconds per JDBC call
 * against a round trip measured in hundreds of microseconds; it is not
 * on any hot path that matters. Set -Dnms.db.guardBatch=false to hand
 * out the raw connection once the callers are fixed.
 */
public final class DbConnect {

    // ================================================================
    // CONFIG
    // ================================================================

    private static final String JDBC_URL =
            System.getProperty("nms.db.url",
                    "jdbc:oracle:thin:@//10.30.4.153:1521/SMMSDB");

    private static final String DB_USER =
            System.getProperty("nms.db.user", "SURAKSHA");

    private static final String DB_PASSWORD =
            System.getProperty("nms.db.password", "Suraksha#1234");
    /*private static final String JDBC_URL =
            System.getProperty("nms.db.url",
                    "jdbc:oracle:thin:@//localhost:1521/XEPDB1");

    private static final String DB_USER =
            System.getProperty("nms.db.user", "surakshaapp");

    private static final String DB_PASSWORD =
            System.getProperty("nms.db.password", "suraksha#123app");*/

    private static final int MAX_POOL_SIZE =
            Integer.getInteger("nms.dbPoolSize", 40);

    /**
     * Equal to the maximum: this is a steady-load pipeline, not a spiky
     * web workload. Letting the pool shrink and re-grow means paying
     * Oracle session establishment (tens of ms) on the hot path.
     */
    private static final int MIN_IDLE =
            Integer.getInteger("nms.dbMinIdle", MAX_POOL_SIZE);

    /**
     * Fail fast rather than blocking a worker indefinitely.
     *
     * A worker stuck in getConnection() holds its chunk and its lane
     * stops. Better to surface a timeout, abandon the chunk, and let
     * the offsets be released than to wedge the lane silently.
     */
    private static final long CONNECTION_TIMEOUT_MS =
            Long.getLong("nms.dbConnTimeoutMs", 10_000L);

    private static final long LEAK_DETECTION_MS =
            Long.getLong("nms.dbLeakMs", 60_000L);

    /** See the class comment. Leave on until the callers are clean. */
    private static final boolean GUARD_BATCH =
            Boolean.parseBoolean(System.getProperty("nms.db.guardBatch", "true"));

    /*
     * ----------------------------------------------------------------
     * WHY THIS IS NOT A STATIC FIELD INITIALIZER
     * ----------------------------------------------------------------
     *
     * The obvious version:
     *
     *     private static final HikariDataSource DS = buildPool();
     *
     * is a trap. Hikari opens and validates a connection inside its
     * constructor, so ANY configuration problem -- wrong host, bad
     * password, missing driver -- throws during class initialisation.
     * The JVM wraps that in ExceptionInInitializerError, which reports
     * the line where the pool was constructed rather than what actually
     * failed, and buries the real error one level down in getCause().
     *
     * Worse, once a class fails to initialise it stays failed. Every
     * later call to DbConnect.anything() throws
     *
     *     NoClassDefFoundError: Could not initialize class DbConnect
     *
     * with no cause attached at all, which reads like a classpath
     * problem and sends you looking in entirely the wrong place.
     *
     * So: build it lazily, catch the failure, log the full cause, and
     * throw something that says what went wrong.
     */
    private static volatile HikariDataSource DS;

    /**
     * The guarded view handed to callers by getConnection().
     * Null outside a batch.
     */
    private static final ThreadLocal<Connection> BATCH = new ThreadLocal<>();

    /**
     * The real pooled connection behind the guard. ONLY this class
     * touches it -- it is what commit/rollback/close actually act on.
     */
    private static final ThreadLocal<Connection> RAW = new ThreadLocal<>();

    private DbConnect() { }

    // ================================================================
    // POOL
    // ================================================================

    /**
     * Build the pool eagerly at a point where failure is readable.
     *
     * Call this from main() BEFORE anything else touches the database,
     * so a misconfiguration fails at startup with a clear message
     * instead of surfacing as an initializer error from whichever
     * worker thread happened to hit it first.
     */
    public static void init() {
        dataSource();
    }

    private static HikariDataSource dataSource() {
        HikariDataSource local = DS;
        if (local != null) return local;

        synchronized (DbConnect.class) {
            if (DS != null) return DS;
            DS = buildPool();
            return DS;
        }
    }

    private static HikariDataSource buildPool() {

        validateConfig();

        HikariConfig cfg = new HikariConfig();

        cfg.setJdbcUrl(JDBC_URL);
        cfg.setUsername(DB_USER);
        cfg.setPassword(DB_PASSWORD);

        /*
         * Driver class not set explicitly. The Oracle driver registers
         * itself through the JDBC 4 service loader, so naming the class
         * only adds a way to be wrong -- and gets you a
         * ClassNotFoundException that looks like a pool problem. Set it
         * only if your classpath has several drivers that could claim
         * this URL.
         */

        cfg.setMaximumPoolSize(MAX_POOL_SIZE);
        cfg.setMinimumIdle(MIN_IDLE);
        cfg.setConnectionTimeout(CONNECTION_TIMEOUT_MS);
        cfg.setLeakDetectionThreshold(LEAK_DETECTION_MS);
        cfg.setPoolName("nms-oracle");
        cfg.setAutoCommit(false);

        /*
         * Fail fast at startup, but with a real timeout rather than the
         * default 1ms, which can trip on a slow first connect to a
         * healthy database. Set -Dnms.dbFailFast=false to let the pool
         * start degraded and retry in the background -- useful if the
         * database comes up after the application.
         */
        cfg.setInitializationFailTimeout(
                Boolean.parseBoolean(System.getProperty("nms.dbFailFast", "true"))
                        ? 30_000L : -1L);

        /*
         * THE TWO PROPERTIES THAT MAKE BATCHING PAY OFF.
         *
         * implicitStatementCacheSize: without it every chunk on every
         * worker re-prepares the same INSERT statements -- a parse round
         * trip each time.
         *
         * defaultRowPrefetch: matters for the sequence block read
         * (SELECT ... CONNECT BY LEVEL <= 50000). At the default of 10
         * that one query becomes thousands of fetch round trips.
         */
        cfg.addDataSourceProperty("oracle.jdbc.implicitStatementCacheSize", "50");
        cfg.addDataSourceProperty("defaultRowPrefetch", "100");

        cfg.addDataSourceProperty("oracle.net.CONNECT_TIMEOUT", "10000");

        /*
         * oracle.jdbc.ReadTimeout DELIBERATELY NOT SET.
         *
         * It is a SOCKET read timeout, not a query timeout. When it
         * fires the driver raises ORA-17002 (SQLState 08006) and the
         * connection is DEAD -- Hikari evicts it and every subsequent
         * call on that proxy throws "Connection is closed". One slow
         * statement therefore destroyed the whole chunk's connection.
         *
         * Use Statement.setQueryTimeout() in the repository layer
         * instead: it cancels the statement and leaves the session
         * usable. See nms.db.queryTimeoutSec in JDBCMsgType.
         */

        try {
            HikariDataSource ds = new HikariDataSource(cfg);

            Log.APP.info("Oracle pool READY | url={} user={} maxPoolSize={} "
                            + "minIdle={} connTimeout={}ms stmtCache=50 prefetch=100 "
                            + "batchGuard={}",
                    JDBC_URL, DB_USER, MAX_POOL_SIZE, MIN_IDLE,
                    CONNECTION_TIMEOUT_MS, GUARD_BATCH ? "ON" : "OFF");

            return ds;

        } catch (Throwable t) {
            /*
             * Unwrap and log before rethrowing. Hikari nests the real
             * problem two or three levels down, and the outer message
             * ("Failed to initialize pool") says nothing useful.
             */
            Throwable root = t;
            while (root.getCause() != null && root.getCause() != root) {
                root = root.getCause();
            }

            Log.APP.error("ORACLE POOL FAILED TO START"
                            + "\n  url      : {}"
                            + "\n  user     : {}"
                            + "\n  poolSize : {}"
                            + "\n  cause    : {}: {}",
                    JDBC_URL, DB_USER, MAX_POOL_SIZE,
                    root.getClass().getName(), root.getMessage(), t);

            hint(root);

            throw new IllegalStateException(
                    "Oracle pool init failed for " + JDBC_URL + " as " + DB_USER
                            + " -- " + root, t);
        }
    }

    /**
     * Catch the configuration mistakes that are cheap to detect here
     * and expensive to diagnose from a driver stack trace.
     */
    private static void validateConfig() {

        if (JDBC_URL == null || JDBC_URL.trim().isEmpty()) {
            throw new IllegalStateException(
                    "nms.db.url is not set -- pass "
                            + "-Dnms.db.url=jdbc:oracle:thin:@//host:1521/SERVICE");
        }

        if (JDBC_URL.contains("dbhost") || JDBC_URL.contains("CHANGEME")) {
            throw new IllegalStateException(
                    "nms.db.url still contains the placeholder host: " + JDBC_URL
                            + " -- set a real -Dnms.db.url");
        }

        if (!JDBC_URL.startsWith("jdbc:oracle:")) {
            throw new IllegalStateException(
                    "nms.db.url does not look like an Oracle URL: " + JDBC_URL);
        }

        if (DB_USER == null || DB_USER.trim().isEmpty()) {
            throw new IllegalStateException("nms.db.user is not set");
        }

        if (DB_PASSWORD == null || DB_PASSWORD.isEmpty()) {
            throw new IllegalStateException(
                    "nms.db.password is empty -- Oracle rejects this with ORA-01005");
        }

        if (MAX_POOL_SIZE < 1) {
            throw new IllegalStateException(
                    "nms.dbPoolSize must be >= 1, got " + MAX_POOL_SIZE);
        }
    }

    /** Turn the common driver errors into an actionable next step. */
    private static void hint(Throwable root) {
        String m = String.valueOf(root.getMessage());
        String c = root.getClass().getSimpleName();

        if (c.contains("UnknownHost")) {
            Log.APP.error("  -> the host in nms.db.url does not resolve from this machine");
        } else if (c.contains("ConnectException") || m.contains("Connection refused")) {
            Log.APP.error("  -> nothing listening on that host/port; check the "
                    + "listener and any firewall");
        } else if (m.contains("ORA-01017")) {
            Log.APP.error("  -> invalid username/password");
        } else if (m.contains("ORA-01005")) {
            Log.APP.error("  -> null or empty password");
        } else if (m.contains("ORA-12514") || m.contains("ORA-12505")) {
            Log.APP.error("  -> the listener does not know that service/SID; "
                    + "check the name after the '/' in the URL");
        } else if (m.contains("ORA-00020")) {
            Log.APP.error("  -> Oracle is at its session limit. nms.dbPoolSize={} "
                    + "may exceed what the instance allows -- talk to the DBA "
                    + "before raising it", MAX_POOL_SIZE);
        } else if (c.contains("ClassNotFound") || c.contains("NoClassDefFound")) {
            Log.APP.error("  -> the Oracle JDBC driver is not on the classpath");
        }
    }

    /**
     * Read by NMSDecodeData.resolveWorkers() to cap the worker count.
     *
     * Exposing this is what makes the cap real. Passing the number in
     * as a separate -D lets the two drift, and the failure mode when
     * they do is invisible -- just slow. NMSDecodeData must initialise
     * DB_POOL_SIZE from here, NOT from Integer.getInteger(..., 0),
     * which silently disables the cap when the property is absent.
     */
    public static int maxPoolSize() {
        return MAX_POOL_SIZE;
    }

    // ================================================================
    // FATAL ERROR DETECTION
    // ================================================================

    /**
     * True when the exception means the CONNECTION is gone, not that one
     * statement failed.
     *
     * SQLState class 08 is "connection exception": 08006 (ORA-17002, IO
     * error), 08003 (already closed), 08S01 (link failure). Hikari uses
     * the same signal to evict the pool entry.
     *
     * Walks the cause chain, because the repository layer wraps
     * SQLException in RuntimeException on the way up.
     */
    public static boolean isFatal(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof SQLException) {
                SQLException se = (SQLException) c;

                String state = se.getSQLState();
                if (state != null && state.startsWith("08")) return true;

                switch (se.getErrorCode()) {
                    case 17002:   // IO error / socket read timeout
                    case 17008:   // closed connection
                    case 3113:    // end-of-file on communication channel
                    case 3114:    // not connected to ORACLE
                    case 28:      // session killed
                    case 1012:    // not logged on
                    case 2396:    // idle time exceeded
                        return true;
                    default:
                        break;
                }
            }
            if (c.getCause() == c) break;
        }
        return false;
    }

    /** True if the connection is dead, by exception class or by asking it. */
    public static boolean isDead(Connection conn, Throwable t) {
        if (isFatal(t)) return true;
        if (conn == null) return true;
        try {
            return conn.isClosed();
        } catch (SQLException e) {
            return true;
        }
    }

    // ================================================================
    // BATCH TRANSACTION (thread-bound)
    // ================================================================

    public static void beginBatch() throws SQLException {
        if (RAW.get() != null) {
            throw new IllegalStateException(
                    "beginBatch() called with a batch already open on "
                            + Thread.currentThread().getName());
        }

        Connection real = dataSource().getConnection();
        real.setAutoCommit(false);

        RAW.set(real);
        BATCH.set(GUARD_BATCH ? guard(real) : real);
    }

    /**
     * The current thread's batch connection. Throws outside a batch.
     *
     * The returned connection is guarded: close(), commit(), rollback()
     * and setAutoCommit() are no-ops that log the caller. Repository
     * methods must take this as a PARAMETER and must not try to end the
     * transaction themselves.
     */
    public static Connection getConnection() {
        Connection c = BATCH.get();
        if (c == null) {
            throw new IllegalStateException(
                    "getConnection() outside a batch on "
                            + Thread.currentThread().getName()
                            + " -- call beginBatch() first");
        }
        return c;
    }

    /**
     * A missing batch here used to return quietly. That is a silent
     * data-loss path: the caller treats the chunk as committed and
     * releases its Kafka offsets with nothing in Oracle. If the batch is
     * gone at commit time, something already rolled it back -- say so.
     */
    public static void commitBatch() throws SQLException {
        Connection real = RAW.get();
        if (real == null) {
            throw new SQLException(
                    "commitBatch() with no open batch on "
                            + Thread.currentThread().getName()
                            + " -- the connection was already released; "
                            + "this chunk is NOT durable");
        }
        try {
            real.commit();
        } finally {
            release(real);
        }
    }

    /**
     * Never throws. Called from catch and finally blocks, where a
     * secondary failure would mask the original error and leak the
     * connection.
     *
     * A rollback on an already-dead connection is expected noise after a
     * fatal error -- one stack trace per worker per chunk buys nothing,
     * so that case is logged at debug.
     */
    public static void rollbackBatch() {
        Connection real = RAW.get();
        if (real == null) {
            BATCH.remove();
            return;
        }
        try {
            if (!real.isClosed()) real.rollback();
        } catch (Exception e) {
            if (isFatal(e)) {
                Log.APP.debug("rollback skipped on dead connection ({})", e.toString());
            } else {
                Log.APP.warn("rollback failed on {}",
                        Thread.currentThread().getName(), e);
            }
        } finally {
            release(real);
        }
    }

    private static void release(Connection real) {
        BATCH.remove();
        RAW.remove();
        try {
            real.close();          // returns to the pool
        } catch (Exception e) {
            Log.APP.warn("connection close failed", e);
        }
    }

    // ================================================================
    // BATCH CONNECTION GUARD
    // ================================================================

    /**
     * Wraps the chunk connection so that the four transaction-ending
     * calls are ignored and reported with the offending caller's stack.
     *
     * Without this, a nested
     *
     *     try (Connection c = DbConnect.getConnection()) { ... }
     *
     * anywhere in the repository layer poisons the rest of the chunk and
     * leaves no evidence of who did it.
     */
    private static Connection guard(Connection real) {
        return (Connection) Proxy.newProxyInstance(
                DbConnect.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> {

                    String name = method.getName();

                    if ("close".equals(name)
                            || "commit".equals(name)
                            || "rollback".equals(name)
                            || "setAutoCommit".equals(name)) {
                        reportMisuse(name);
                        return null;              // all four are void
                    }

                    if ("toString".equals(name)) {
                        return "guardedBatch[" + real + "]";
                    }
                    if ("hashCode".equals(name)) {
                        return System.identityHashCode(proxy);
                    }
                    if ("equals".equals(name)) {
                        return args != null && args.length == 1 && proxy == args[0];
                    }

                    try {
                        return method.invoke(real, args);
                    } catch (InvocationTargetException ite) {
                        /* Preserve the original SQLException, and with it
                         * the SQLState that isFatal() depends on. */
                        throw ite.getCause();
                    }
                });
    }

    private static void reportMisuse(String call) {

        StringBuilder sb = new StringBuilder(640);

        for (StackTraceElement e : new Throwable().getStackTrace()) {
            String cn = e.getClassName();
            if (cn.startsWith("jdk.proxy")
                    || cn.startsWith("com.sun.proxy")
                    || cn.startsWith("java.lang.reflect")
                    || cn.equals(DbConnect.class.getName())) {
                continue;
            }
            sb.append("\n    at ").append(e);
            if (sb.length() > 1200) break;
        }

        Log.APP.error("BATCH CONNECTION MISUSE | {}() called on the chunk connection "
                        + "on {} -- IGNORED. Only DbConnect may end this transaction. "
                        + "Fix the caller to take the Connection as a parameter "
                        + "instead of opening or closing its own."
                        + "\n  caller:{}",
                call, Thread.currentThread().getName(), sb);
    }

    // ================================================================
    // SHORT-LIVED CONNECTION
    // ================================================================

    /**
     * A connection OUTSIDE the batch transaction. Caller must close it
     * (use try-with-resources). This one is NOT guarded -- closing it is
     * the caller's job.
     *
     * Used for sequence block refills. Deliberately not the batch
     * connection: sequence values are not transactional in Oracle, and
     * drawing them inside the chunk transaction would mean a rollback
     * leaves the id block holding values the caller thinks were never
     * issued -- harmless for surrogate keys, but confusing, and it
     * needlessly extends the chunk's connection hold.
     *
     * With a 50,000-id block and 512-record chunks this is called
     * roughly once per 100 chunks, so the checkout cost is irrelevant.
     *
     * DO NOT use this inside a chunk for ordinary writes: those rows
     * would commit independently of the chunk transaction, so a
     * rolled-back chunk would leave them orphaned in Oracle.
     */
    public static Connection newConnection() throws SQLException {
        Connection c = dataSource().getConnection();
        c.setAutoCommit(true);
        return c;
    }

    // ================================================================
    // OBSERVABILITY
    // ================================================================

    /**
     * Pool state for the metrics line. Add to the DECODER log output:
     *
     *   Log.APP.info("DECODER | {} | {}", decoder.stats(), DbConnect.poolStats());
     *
     * `pending` is the number to watch. Anything consistently above
     * zero means workers are queuing for connections, which is the
     * condition nms-diag.sh reports as "BLOCKED on DB pool". Seeing it
     * in the metrics line means you notice without taking a thread dump.
     */
    public static String poolStats() {
        try {
            HikariDataSource ds = DS;
            if (ds == null) return "pool not initialised";
            com.zaxxer.hikari.HikariPoolMXBean mx = ds.getHikariPoolMXBean();
            return "pool active=" + mx.getActiveConnections()
                    + " idle=" + mx.getIdleConnections()
                    + " total=" + mx.getTotalConnections()
                    + " pending=" + mx.getThreadsAwaitingConnection()
                    + "/" + MAX_POOL_SIZE;
        } catch (Exception e) {
            return "pool stats unavailable";
        }
    }

    public static void shutdown() {
        try {
            HikariDataSource ds = DS;
            if (ds != null) ds.close();
        } catch (Exception e) {
            Log.APP.warn("pool shutdown failed", e);
        }
    }
}