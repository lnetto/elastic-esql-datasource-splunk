/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@link S3BucketStore} against an endpoint that answers as S3 does, and against ones that don't. */
class S3BucketStoreTests {

    private static S3BucketStore store(FakeS3 s3) {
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
            Duration.ofSeconds(30)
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
                    Duration.ofMillis(1_000 + i), Duration.ofSeconds(30));
                assertTrue(store.list(entry -> {}), "a store still works after its client left the cache");
                assertTrue(S3BucketStore.clientCount() <= S3BucketStore.MAX_CLIENTS);
            }
        }
    }
}
