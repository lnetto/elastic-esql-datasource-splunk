/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import java.io.IOException;
import java.io.InputStream;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * A response body that fails a read the endpoint leaves waiting for longer than a timeout. The JDK HttpClient has
 * a connect timeout and a timeout for the response's headers, but none for its body: a read of one that stops
 * arriving waits for ever, and so would the query.
 *
 * <p>Only the time a read spends waiting counts: a journal that takes hours to read, or a reader that leaves the
 * stream alone for a while, never times out. A watchdog thread shared by all streams looks at each open one a few
 * times per timeout; when a read has been waiting too long it closes the body, which drops the connection and wakes
 * the reader, and that read (and any later one) fails with a {@link BucketStore.StoreException}. The JDK's stream
 * takes a {@code close()} from another thread, which is also how a cancelled query gets out of a waiting read.
 */
final class StallTimeoutInputStream extends InputStream {

    private static final long NOT_READING = Long.MIN_VALUE;

    /** One daemon thread, started with the first S3 response; a check is a couple of volatile reads. */
    private static final class Watchdog {
        static final ScheduledThreadPoolExecutor EXECUTOR = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "esql-splunk-s3-read-timeout");
            t.setDaemon(true);
            return t;
        });
        static {
            EXECUTOR.setRemoveOnCancelPolicy(true);
        }
    }

    private final InputStream in;
    private final long timeoutNanos;
    private final String what;
    private final ScheduledFuture<?> check;
    /** {@link System#nanoTime} when the read now waiting on {@link #in} began. */
    private volatile long readingSince = NOT_READING;
    private volatile boolean timedOut;

    /** @param what the object being read, for the error message */
    StallTimeoutInputStream(InputStream in, Duration timeout, String what) {
        this.in = in;
        this.timeoutNanos = timeout.toNanos();
        this.what = what;
        long period = Math.max(TimeUnit.MILLISECONDS.toNanos(10), Math.min(TimeUnit.SECONDS.toNanos(1), timeoutNanos / 4));
        // The watchdog only holds the stream weakly: one that is dropped without close() doesn't keep its check.
        Check task = new Check(this);
        this.check = Watchdog.EXECUTOR.scheduleWithFixedDelay(task, period, period, TimeUnit.NANOSECONDS);
        task.self = check;
    }

    private static final class Check implements Runnable {
        private final WeakReference<StallTimeoutInputStream> stream;
        volatile ScheduledFuture<?> self;

        Check(StallTimeoutInputStream stream) {
            this.stream = new WeakReference<>(stream);
        }

        @Override
        public void run() {
            StallTimeoutInputStream s = stream.get();
            if (s == null) {
                ScheduledFuture<?> f = self;
                if (f != null) {
                    f.cancel(false);
                }
                return;
            }
            s.checkStalled();
        }
    }

    private void checkStalled() {
        long since = readingSince;
        if (since != NOT_READING && System.nanoTime() - since >= timeoutNanos) {
            timedOut = true;
            check.cancel(false);
            try {
                in.close();             // wakes the waiting read and releases the connection
            } catch (IOException | RuntimeException e) {
                // the read fails either way
            }
        }
    }

    private BucketStore.StoreException stalled() {
        return new BucketStore.StoreException(
            0,
            "S3 read of [" + what + "] timed out: no data for " + TimeUnit.NANOSECONDS.toMillis(timeoutNanos) + " ms (read_timeout_ms)"
        );
    }

    @Override
    public int read() throws IOException {
        byte[] one = new byte[1];
        int n = read(one, 0, 1);
        return n < 0 ? -1 : one[0] & 0xFF;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        if (timedOut) {
            throw stalled();
        }
        if (len == 0) {
            return 0;
        }
        readingSince = System.nanoTime();
        try {
            int n = in.read(b, off, len);
            if (n < 0 && timedOut) {
                throw stalled();        // the end of a body the watchdog closed is not the end of the object
            }
            return n;
        } catch (IOException e) {
            if (timedOut && e instanceof BucketStore.StoreException == false) {
                BucketStore.StoreException stalled = stalled();
                stalled.addSuppressed(e);
                throw stalled;
            }
            throw e;
        } finally {
            readingSince = NOT_READING;
        }
    }

    @Override
    public int available() throws IOException {
        return in.available();
    }

    @Override
    public void close() throws IOException {
        check.cancel(false);
        in.close();
    }
}
