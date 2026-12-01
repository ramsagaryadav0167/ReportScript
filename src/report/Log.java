package report;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Logger holder.
 *
 * Why a separate class: the logging backend resolves ${nms.instanceId} and
 * ${nms.logDir} in the log file names when it first initialises, i.e. on the
 * very first LoggerFactory.getLogger() call. If the loggers were static fields
 * of UdpKafkaConsumer they would initialise during that class's static init —
 * before main() has had a chance to read the instance name and publish it.
 * Holding them here defers initialisation to first use, which happens after
 * UdpKafkaConsumer.main() has set both properties.
 *
 * Nothing in this class may be touched before those properties are set.
 */
public final class Log {

    private Log() {}

    /** Operational log: startup, rebalances, errors, shutdown. */
    public static final Logger APP = LoggerFactory.getLogger("nms.udp");

    /** Throughput line, per-IP table and timings. Routed to its own file. */
    public static final Logger REPORT = LoggerFactory.getLogger("nms.report");

    /**
     * Per-IP / per-packet-type daily counts, written by DailyPacketReport.
     *
     * Its own logger rather than a reuse of REPORT because the two have
     * different lifetimes: REPORT is a continuous event stream capped by
     * size, this one is a table emitted a few times a day that has to be
     * kept per calendar day. log4j.properties gives it a
     * DailyRollingFileAppender and additivity=false, so it does not
     * inherit REPORT's appender despite the name being a child of it.
     */
    static final Logger DAILY = LoggerFactory.getLogger("nms.report.daily");

    /**
     * Throughput history as CSV, one row per metrics interval.
     *
     * Separate from REPORT because the two have different readers: the
     * report file is prose for whoever is on the box right now, this is
     * a time series to load into a spreadsheet or Grafana afterwards.
     * Keeping them in one file means stripping prose out of the CSV or
     * CSV out of the prose, every time.
     */
    public static final Logger TPS = LoggerFactory.getLogger("nms.report.tps");

    /**
     * Flushes and closes the logging backend so buffered events are not lost
     * when the JVM exits.
     *
     * Done reflectively on purpose: the project binds to log4j 1.x today and
     * may move to logback or log4j2 later. A direct reference to either would
     * make this class fail to compile against the other, and a shutdown flush
     * is not worth a hard dependency. Unknown backends are simply skipped —
     * failing to flush the log must never be what stops the process exiting.
     *
     * Call this LAST. DailyPacketReport.shutdown() writes its closing table
     * through DAILY; once this method has run those lines go nowhere.
     */
    public static void shutdown() {
        // log4j 1.x
        if (invokeStatic("org.apache.log4j.LogManager", "shutdown")) return;

        // logback
        try {
            Object factory = LoggerFactory.getILoggerFactory();
            Class<?> ctx = Class.forName("ch.qos.logback.classic.LoggerContext");
            if (ctx.isInstance(factory)) {
                ctx.getMethod("stop").invoke(factory);
                return;
            }
        } catch (Throwable ignored) {
            // Not logback, or logback absent.
        }

        // log4j2
        invokeStatic("org.apache.logging.log4j.LogManager", "shutdown");
    }

    private static boolean invokeStatic(String className, String method) {
        try {
            Class.forName(className).getMethod(method).invoke(null);
            return true;
        } catch (Throwable t) {
            return false;
        }
    }
}