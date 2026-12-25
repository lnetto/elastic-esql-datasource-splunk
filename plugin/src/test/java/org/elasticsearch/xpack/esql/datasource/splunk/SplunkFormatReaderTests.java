/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The node-wide cache of sampled field names, through {@link SplunkFormatReader#metadata}. Each test has its own S3
 * bucket name: the cache outlives a test.
 */
class SplunkFormatReaderTests {

    static {
        // Elasticsearch classes log; outside a node, logging needs setting up first
        LogConfigurator.configureESLogging();
    }

    /** The fake S3 is plain http, which the cluster settings have to allow ({@link EndpointPolicyTests}). */
    @BeforeEach
    void allowHttp() {
        EndpointPolicy.set(List.of(), true);
    }

    @AfterEach
    void defaults() {
        EndpointPolicy.set(List.of(), false);
    }

    private static final String JOURNAL = "/vol/idx/db/db_2_1_0/rawdata/journal";

    private static byte[] journal(String... fields) {
        return FieldDiscoveryTests.journalWithFields(List.of(fields));
    }

    /** The {@code splunk.fields.*} columns of the dataset {@code splunks3://<bucket>/vol/**} at that endpoint. */
    private static List<String> fields(FakeS3 s3, String bucket, Map<String, Object> settings) throws IOException {
        Map<String, Object> config = new HashMap<>(settings);
        config.put(SplunkConfig.ROOT_KEY, "splunks3://" + bucket + "/vol");
        config.put("endpoint", s3.endpoint());
        StoragePath path = StoragePath.of("splunks3://" + bucket + "/vol/idx/db/db_2_1_0/rawdata/" + SplunkStorageProvider.JOURNAL);
        SplunkFormatReader reader = new SplunkFormatReader(null, config, null, null);
        return reader.metadata(new SplunkStorageProvider.JournalObject(path, config, -1, null))
            .schema()
            .stream()
            .map(Attribute::name)
            .filter(n -> n.startsWith(SplunkSchema.FIELDS_PREFIX))
            .map(n -> n.substring(SplunkSchema.FIELDS_PREFIX.length()))
            .toList();
    }

    @Test
    void sampledFieldsAreCached() throws IOException {
        try (FakeS3 s3 = new FakeS3()) {
            s3.put("cached" + JOURNAL, journal("alpha", "beta"));
            assertEquals(List.of("alpha", "beta"), fields(s3, "cached", Map.of()));
            int requests = s3.requests.get();
            assertEquals(List.of("alpha", "beta"), fields(s3, "cached", Map.of()));
            assertEquals(requests, s3.requests.get());
        }
    }

    /** The same {@code splunks3://bucket/prefix} at another endpoint is another store: it never sees the first one's names. */
    @Test
    void sameLocationAtAnotherEndpointHasItsOwnFields() throws IOException {
        try (FakeS3 mine = new FakeS3(); FakeS3 theirs = new FakeS3()) {
            mine.put("shared" + JOURNAL, journal("mine"));
            theirs.put("shared" + JOURNAL, journal("theirs"));
            assertEquals(List.of("mine"), fields(mine, "shared", Map.of()));
            assertEquals(List.of("theirs"), fields(theirs, "shared", Map.of()));
            assertEquals(List.of("mine"), fields(mine, "shared", Map.of()));
        }
    }

    @Test
    void otherCredentialsOrRegionHaveTheirOwnFields() throws IOException {
        try (FakeS3 s3 = new FakeS3()) {
            s3.put("creds" + JOURNAL, journal("first"));
            Map<String, Object> alice = Map.of("access_key", "AKIAALICE", "secret_key", "alice-secret");
            assertEquals(List.of("first"), fields(s3, "creds", alice));
            // what the store holds now is only seen by a dataset that is not the first one
            s3.put("creds" + JOURNAL, journal("second"));
            assertEquals(List.of("first"), fields(s3, "creds", alice));
            assertEquals(List.of("second"), fields(s3, "creds", Map.of("access_key", "AKIABOB", "secret_key", "alice-secret")));
            assertEquals(List.of("second"), fields(s3, "creds", Map.of("access_key", "AKIAALICE", "secret_key", "other-secret")));
            assertEquals(List.of("second"), fields(s3, "creds", Map.of()));
            Map<String, Object> elsewhere = new HashMap<>(alice);
            elsewhere.put("region", "eu-west-1");
            assertEquals(List.of("second"), fields(s3, "creds", elsewhere));
            Map<String, Object> virtualHost = new HashMap<>(alice);
            virtualHost.put("path_style", true);
            assertEquals(List.of("first"), fields(s3, "creds", virtualHost), "path_style is already true with an endpoint");
        }
    }

    /** A store that doesn't answer holds up its own dataset's queries, and nobody else's. */
    @Test
    void slowStoreDoesNotBlockAnotherDataset() throws Exception {
        try (FakeS3 slow = new FakeS3(); FakeS3 fast = new FakeS3()) {
            CountDownLatch asked = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            slow.responder = exchange -> {
                asked.countDown();
                try {
                    release.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return false;
            };
            slow.put("stalls" + JOURNAL, journal("slow"));
            fast.put("stalls" + JOURNAL, journal("fast"));
            CompletableFuture<List<String>> stalled = CompletableFuture.supplyAsync(() -> {
                try {
                    return fields(slow, "stalls", Map.of());
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
            try {
                assertTrue(asked.await(10, TimeUnit.SECONDS));
                assertEquals(List.of("fast"), assertTimeoutPreemptively(Duration.ofSeconds(5), () -> fields(fast, "stalls", Map.of())));
            } finally {
                release.countDown();
            }
            assertEquals(List.of("slow"), stalled.get(20, TimeUnit.SECONDS));
        }
    }

    @Test
    void failedSamplingIsNotCached() throws IOException {
        try (FakeS3 s3 = new FakeS3()) {
            s3.put("recovers" + JOURNAL, journal("alpha"));
            s3.responder = exchange -> {
                FakeS3.send(exchange, 403, "<Error><Code>AccessDenied</Code><Message>Access Denied.</Message></Error>");
                return true;
            };
            RuntimeException e = assertThrows(RuntimeException.class, () -> fields(s3, "recovers", Map.of()));
            assertTrue(e.getMessage().contains("HTTP 403: AccessDenied"), e.getMessage());
            s3.responder = null;
            assertEquals(List.of("alpha"), fields(s3, "recovers", Map.of()));
        }
    }

    @Test
    void queriesOfOneDatasetShareOneSampling() throws Exception {
        try (FakeS3 s3 = new FakeS3()) {
            s3.put("shares" + JOURNAL, journal("alpha"));
            CountDownLatch release = new CountDownLatch(1);
            s3.responder = exchange -> {
                try {
                    release.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return false;
            };
            List<CompletableFuture<List<String>>> queries = new java.util.ArrayList<>();
            for (int i = 0; i < 4; i++) {
                queries.add(CompletableFuture.supplyAsync(() -> {
                    try {
                        return fields(s3, "shares", Map.of());
                    } catch (IOException e) {
                        throw new AssertionError(e);
                    }
                }));
            }
            release.countDown();
            for (CompletableFuture<List<String>> q : queries) {
                assertEquals(List.of("alpha"), q.get(20, TimeUnit.SECONDS));
            }
            assertEquals(2, s3.requests.get(), "one listing and one journal");
        }
    }

    @Test
    void cacheHoldsALimitedNumberOfDatasets() throws IOException {
        try (FakeS3 s3 = new FakeS3()) {
            s3.put("many" + JOURNAL, journal("alpha"));
            for (int i = 0; i < SplunkFormatReader.FIELD_CACHE_MAX + 10; i++) {
                assertEquals(List.of("alpha"), fields(s3, "many", Map.of("index", "i" + i)));
                assertTrue(SplunkFormatReader.fieldCacheSize() <= SplunkFormatReader.FIELD_CACHE_MAX);
            }
            // the most recent is still there, the least recent was dropped and is sampled again
            int requests = s3.requests.get();
            fields(s3, "many", Map.of("index", "i" + (SplunkFormatReader.FIELD_CACHE_MAX + 9)));
            assertEquals(requests, s3.requests.get());
            fields(s3, "many", Map.of("index", "i0"));
            assertEquals(requests + 2, s3.requests.get());
        }
    }

    @Test
    void cacheKeyHoldsNoSecret() {
        SplunkConfig cfg = SplunkConfig.parse("splunks3://b/vol/**", Map.of("access_key", "AKIAALICE", "secret_key", "alice-secret"));
        String key = SplunkFormatReader.fieldCacheKey(cfg, Map.of()).toString();
        assertTrue(key.contains("splunks3://b/vol"), key);
        assertTrue(key.contains("AKIAALICE") == false && key.contains("alice-secret") == false, key);
        // a value with the separator of a joined key in it is still one value
        assertTrue(
            SplunkFormatReader.fieldCacheKey(cfg, Map.of("index", "a|b")).equals(
                SplunkFormatReader.fieldCacheKey(cfg, Map.of("index", "a", "index_pattern", "b"))
            ) == false
        );
    }
}
