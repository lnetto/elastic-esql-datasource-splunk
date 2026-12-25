/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@link S3BucketStore} against an endpoint that answers as S3 does, and against ones that don't. */
class S3BucketStoreTests {

    private static S3BucketStore store(FakeS3 s3) {
        return store(s3, Duration.ofSeconds(30));
    }

    private static S3BucketStore store(FakeS3 s3, Duration readTimeout) {
        return new S3BucketStore(
            "bkt",
            "vol",
            URI.create(s3.endpoint()),
            true,
            "us-east-1",
            null,
            null,
            null,
            Duration.ofSeconds(5),
            Duration.ofSeconds(30),
            readTimeout
        );
    }

    @Test
    void listsAndReads() throws IOException {
        try (FakeS3 s3 = new FakeS3(); S3BucketStore store = store(s3)) {
            s3.put("bkt/vol/idx/db/db_2_1_0/rawdata/journal.gz", "journal".getBytes(StandardCharsets.UTF_8));
            s3.put("bkt/vol/idx/db/db_2_1_0/1.tsidx", new byte[3]);
            s3.put("bkt/other/rawdata/journal.gz", new byte[3]);
            List<BucketStore.Entry> entries = new ArrayList<>();
            assertTrue(store.list(entries::add));
            assertEquals(List.of(new BucketStore.Entry("idx/db/db_2_1_0/rawdata/journal.gz", 7, 1704067200000L)), entries);
            assertEquals("journal", new String(store.open(entries.get(0).key()).readAllBytes(), StandardCharsets.UTF_8));
            assertEquals("nal", new String(store.open(entries.get(0).key(), 4).readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void s3ErrorIsReportedByCodeAndMessage() throws IOException {
        try (FakeS3 s3 = new FakeS3(); S3BucketStore store = store(s3)) {
            s3.responder = exchange -> {
                FakeS3.send(exchange, 403, """
                    <?xml version="1.0" encoding="UTF-8"?>
                    <Error><Code>SignatureDoesNotMatch</Code><Message>The request signature we calculated does not match.</Message>\
                    <RequestId>1</RequestId></Error>""");
                return true;
            };
            BucketStore.StoreException e = assertThrows(BucketStore.StoreException.class, () -> store.open("x"));
            assertEquals(403, e.status());
            assertEquals(
                "S3 GET [vol/x] returned HTTP 403: SignatureDoesNotMatch: The request signature we calculated does not match.",
                e.getMessage()
            );
            BucketStore.StoreException missing = assertThrows(BucketStore.StoreException.class, () -> {
                s3.responder = null;
                store.open("x");
            });
            assertEquals("S3 GET [vol/x] returned HTTP 404: NoSuchKey: The specified key does not exist.", missing.getMessage());
        }
    }

    /** With a user-chosen endpoint, the "S3" may be any service the node can reach: its pages are not the user's to read. */
    @Test
    void bodyOfAnErrorThatIsNotS3IsNotReported() throws IOException {
        try (FakeS3 s3 = new FakeS3(); S3BucketStore store = store(s3)) {
            s3.responder = exchange -> {
                FakeS3.send(exchange, 403, "<html><body>internal admin console, token=hunter2</body></html>");
                return true;
            };
            BucketStore.StoreException e = assertThrows(BucketStore.StoreException.class, () -> store.list(entry -> {}));
            assertEquals(403, e.status());
            assertEquals("S3 GET [bkt] returned HTTP 403", e.getMessage());
        }
    }

    /** A redirect would lead away from the endpoint the cluster's settings allowed: it is an error, not followed. */
    @Test
    void redirectsAreNotFollowed() throws IOException {
        try (FakeS3 s3 = new FakeS3(); S3BucketStore store = store(s3)) {
            s3.put("bkt/vol/elsewhere", "secret".getBytes(StandardCharsets.UTF_8));
            for (int status : new int[] { 301, 302, 303, 307, 308 }) {
                int before = s3.requests.get();
                s3.responder = exchange -> {
                    if (exchange.getRequestURI().getPath().endsWith("/elsewhere")) {
                        return false;
                    }
                    exchange.getResponseHeaders().add("Location", s3.endpoint() + "/bkt/vol/elsewhere");
                    FakeS3.send(exchange, status, "");
                    return true;
                };
                BucketStore.StoreException e = assertThrows(BucketStore.StoreException.class, () -> store.open("x"));
                assertEquals(status, e.status());
                assertEquals("S3 GET [vol/x] returned HTTP " + status, e.getMessage());
                assertEquals(before + 1, s3.requests.get());
            }
        }
    }

    @Test
    void onlyAnS3ErrorDocumentIsQuoted() {
        assertEquals("AccessDenied: Access Denied.", S3BucketStore.s3Error("<Error><Code>AccessDenied</Code><Message>Access Denied.</Message></Error>"));
        assertEquals("NoSuchBucket", S3BucketStore.s3Error("<Error><Code>NoSuchBucket</Code></Error>"));
        assertEquals("", S3BucketStore.s3Error(""));
        assertEquals("", S3BucketStore.s3Error("{\"secret\": \"hunter2\"}"));
        // a code is a short token; anything else between the tags is somebody's page
        assertEquals("", S3BucketStore.s3Error("<Code>root:x:0:0:root:/root:/bin/bash</Code>"));
        assertEquals("", S3BucketStore.s3Error("<Code>" + "A".repeat(200) + "</Code>"));
        String quoted = S3BucketStore.s3Error("<Code>Denied</Code><Message>" + "m".repeat(5000) + "\nsecond line</Message>");
        assertTrue(quoted.length() < 300, quoted);
        assertFalse(quoted.contains("\n"));
    }

    /** A listing whose every page says there is more. */
    private static FakeS3.Responder endlessListing() {
        AtomicInteger page = new AtomicInteger();
        return exchange -> {
            int n = page.incrementAndGet();
            FakeS3.send(exchange, 200, "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>t" + n
                + "</NextContinuationToken><Contents><Key>vol/idx/db/db_" + n + "_1_0/rawdata/journal.gz</Key><Size>1</Size>"
                + "</Contents></ListBucketResult>");
            return true;
        };
    }

    @Test
    void listingThatNeverEndsIsCutOff() throws IOException {
        try (FakeS3 s3 = new FakeS3(); S3BucketStore store = store(s3)) {
            s3.responder = endlessListing();
            List<BucketStore.Entry> entries = new ArrayList<>();
            IOException pages = assertThrows(IOException.class, () -> store.list(entries::add, null, 5, 1_000));
            assertTrue(pages.getMessage().contains("did not end after 5 pages"), pages.getMessage());
            assertEquals(5, s3.requests.get());
            assertEquals(5, entries.size());
            IOException keys = assertThrows(IOException.class, () -> store.list(entry -> {}, null, 1_000, 3));
            assertTrue(keys.getMessage().contains("more than 3 objects"), keys.getMessage());
            assertEquals(5 + 4, s3.requests.get());
        }
    }

    @Test
    void httpClientsAreLimited() throws IOException {
        try (FakeS3 s3 = new FakeS3()) {
            s3.put("bkt/vol/idx/db/db_2_1_0/rawdata/journal.gz", new byte[1]);
            for (int i = 0; i < 3 * S3BucketStore.MAX_CLIENTS; i++) {
                S3BucketStore store = new S3BucketStore("bkt", "vol", URI.create(s3.endpoint()), true, "us-east-1", null, null, null,
                    Duration.ofMillis(1_000 + i), Duration.ofSeconds(30), Duration.ofSeconds(30));
                assertTrue(store.list(entry -> {}), "a store still works after its client left the cache");
                assertTrue(S3BucketStore.clientCount() <= S3BucketStore.MAX_CLIENTS);
            }
        }
    }

    /** Answers 200 with {@code first}, then keeps the response open without sending more until {@code release} is counted down. */
    private static FakeS3.Responder stallsAfter(String first, CountDownLatch release) {
        return exchange -> {
            exchange.sendResponseHeaders(200, 0);       // chunked: the body has no announced end
            OutputStream out = exchange.getResponseBody();
            out.write(first.getBytes(StandardCharsets.UTF_8));
            out.flush();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return true;
        };
    }

    /** The body stops arriving: the read fails after {@code read_timeout_ms}, where it used to wait for ever. */
    @Test
    void bodyThatStallsTimesOut() throws IOException {
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Boolean> connectionClosed = new CompletableFuture<>();
        try (FakeS3 s3 = new FakeS3(); S3BucketStore store = store(s3, Duration.ofMillis(300))) {
            FakeS3.Responder stall = stallsAfter("journ", release);
            s3.responder = exchange -> {
                stall.respond(exchange);
                // once the client has given up: writing on fails if it dropped the connection (and would block if not)
                try {
                    for (int i = 0; i < 1_000; i++) {
                        exchange.getResponseBody().write(new byte[64 * 1024]);
                        exchange.getResponseBody().flush();
                    }
                    connectionClosed.complete(false);
                } catch (IOException e) {
                    connectionClosed.complete(true);
                }
                return true;
            };
            assertTimeoutPreemptively(Duration.ofSeconds(20), () -> {
                InputStream in = store.open("idx/db/db_2_1_0/rawdata/journal.gz");
                assertEquals("journ", new String(in.readNBytes(5), StandardCharsets.UTF_8));
                long start = System.nanoTime();
                BucketStore.StoreException e = assertThrows(BucketStore.StoreException.class, in::read);
                long waited = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertEquals(
                    "S3 read of [vol/idx/db/db_2_1_0/rawdata/journal.gz] timed out: no data for 300 ms (read_timeout_ms)",
                    e.getMessage()
                );
                assertTrue(waited >= 250 && waited < 10_000, "waited " + waited + " ms");
                // the timeout itself drops the connection, before anyone closes the stream
                release.countDown();
                assertTrue(connectionClosed.get(10, TimeUnit.SECONDS), "the connection is dropped, not left open");
                // it stays failed, and closing it is fine
                assertThrows(BucketStore.StoreException.class, () -> in.read(new byte[8], 0, 8));
                in.close();
            });
        } finally {
            release.countDown();
        }
    }

    @Test
    void listingThatStallsTimesOut() throws IOException {
        CountDownLatch release = new CountDownLatch(1);
        try (FakeS3 s3 = new FakeS3(); S3BucketStore store = store(s3, Duration.ofMillis(300))) {
            s3.responder = stallsAfter("<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>vol/idx", release);
            assertTimeoutPreemptively(Duration.ofSeconds(20), () -> {
                BucketStore.StoreException e = assertThrows(BucketStore.StoreException.class, () -> store.list(entry -> {}));
                assertEquals("S3 read of [bkt] timed out: no data for 300 ms (read_timeout_ms)", e.getMessage());
            });
        } finally {
            release.countDown();
        }
    }

    /** An error's body is read too, to quote the S3 error in it. */
    @Test
    void errorBodyThatStallsTimesOut() throws IOException {
        CountDownLatch release = new CountDownLatch(1);
        try (FakeS3 s3 = new FakeS3(); S3BucketStore store = store(s3, Duration.ofMillis(300))) {
            s3.responder = exchange -> {
                exchange.sendResponseHeaders(403, 0);
                exchange.getResponseBody().flush();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return true;
            };
            assertTimeoutPreemptively(Duration.ofSeconds(20), () -> {
                BucketStore.StoreException e = assertThrows(BucketStore.StoreException.class, () -> store.open("x"));
                assertTrue(e.getMessage().contains("timed out: no data for 300 ms"), e.getMessage());
            });
        } finally {
            release.countDown();
        }
    }

    /** The timeout is for a silence, not for the whole body: one that keeps arriving may take as long as it likes. */
    @Test
    void slowBodyThatKeepsArrivingIsReadWhole() throws IOException {
        try (FakeS3 s3 = new FakeS3(); S3BucketStore store = store(s3, Duration.ofMillis(600))) {
            s3.responder = exchange -> {
                exchange.sendResponseHeaders(200, 0);
                OutputStream out = exchange.getResponseBody();
                for (int i = 0; i < 12; i++) {          // 1.8 s in all, three times the timeout
                    out.write('a' + i);
                    out.flush();
                    try {
                        Thread.sleep(150);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                out.close();
                return true;
            };
            try (InputStream in = store.open("x")) {
                assertEquals("abcdefghijkl", new String(in.readAllBytes(), StandardCharsets.UTF_8));
            }
        }
    }

    /** Nor does a reader that leaves the stream alone for longer than the timeout lose it. */
    @Test
    void slowReaderIsNotTimedOut() throws Exception {
        try (FakeS3 s3 = new FakeS3(); S3BucketStore store = store(s3, Duration.ofMillis(200))) {
            s3.put("bkt/vol/x", "journal".getBytes(StandardCharsets.UTF_8));
            try (InputStream in = store.open("x")) {
                assertEquals('j', in.read());
                Thread.sleep(700);
                assertEquals("ournal", new String(in.readAllBytes(), StandardCharsets.UTF_8));
            }
        }
    }

    /** Closing the stream from another thread, as a cancelled query does, ends a waiting read at once, as it did before. */
    @Test
    void closeEndsAWaitingRead() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (FakeS3 s3 = new FakeS3(); S3BucketStore store = store(s3, Duration.ofSeconds(60))) {
            s3.responder = stallsAfter("j", release);
            InputStream in = store.open("x");
            assertEquals('j', in.read());
            CompletableFuture<Throwable> read = CompletableFuture.supplyAsync(() -> {
                try {
                    return new AssertionError("read returned " + in.read());
                } catch (IOException e) {
                    return e;
                }
            });
            Thread.sleep(200);
            assertFalse(read.isDone());
            in.close();
            Throwable e = read.get(10, TimeUnit.SECONDS);
            assertTrue(e instanceof IOException && e instanceof BucketStore.StoreException == false, String.valueOf(e));
        } finally {
            release.countDown();
        }
    }
}
