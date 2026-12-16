/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BucketDiscoveryTests {

    /** An in-memory store: key -> bytes. */
    static final class MemStore implements BucketStore {
        final Map<String, byte[]> objects = new TreeMap<>();

        MemStore put(String key, String content) {
            objects.put(key, content.getBytes(StandardCharsets.UTF_8));
            return this;
        }

        @Override
        public boolean list(Consumer<Entry> sink) {
            objects.forEach((k, v) -> {
                if (BucketStore.interesting(k)) {
                    sink.accept(new Entry(k, v.length, 1000L * v.length));
                }
            });
            return objects.isEmpty() == false;
        }

        @Override
        public boolean listDir(Consumer<Entry> sink) {
            objects.forEach((k, v) -> {
                if (k.indexOf('/') < 0) {
                    sink.accept(new Entry(k, v.length, 0));
                }
            });
            return objects.isEmpty() == false;
        }

        @Override
        public InputStream open(String key) throws IOException {
            byte[] b = objects.get(key);
            if (b == null) {
                throw new StoreException(404, "no " + key);
            }
            return new ByteArrayInputStream(b);
        }

        @Override
        public String describe() {
            return "mem";
        }

        @Override
        public void close() {}
    }

    private static final String RECEIPT = """
        {"objects":[{"name":"main/db/2a/48/11~AAA/guidSplunk-B/rawdata/journal.zst"}],
         "manifest":{"path":"db_1706745600_1704067200_11_AAA"}}""";

    @Test
    void smartStoreBucketIsOneEntryEvenWithTwoCopies() throws IOException {
        MemStore store = new MemStore().put("main/db/2a/48/11~AAA/receipt.json", RECEIPT)
            .put("main/db/2a/48/11~AAA/guidSplunk-A/rawdata/journal.zst", "aaaa")
            .put("main/db/2a/48/11~AAA/guidSplunk-B/rawdata/journal.zst", "bbbbbb")
            .put("main/db/2a/48/11~AAA/guidSplunk-B/rawdata/slicesv2.dat", "x")
            .put("main/db/2a/48/11~AAA/guidSplunk-B/1234.tsidx", "x");
        BucketDiscovery.Listing l = BucketDiscovery.discover(store, "volume", null, null, -1, -1);
        assertTrue(l.rootExists());
        assertEquals(1, l.buckets().size());
        BucketDiscovery.BucketRef b = l.buckets().get(0);
        assertEquals("main", b.index());
        assertEquals("11~AAA", b.bucketId());
        assertEquals("main/db/2a/48/11~AAA/guidSplunk-B/rawdata", b.journalDir(), "the copy the receipt names");
        assertEquals(6, b.storedBytes());
        assertEquals(6000, b.lastModifiedMillis());
        assertEquals("main/db/2a/48/11~AAA", BucketDiscovery.bucketDirOf(b.journalDir()));
    }

    @Test
    void earliestLatestPruneByNameAndReceipt() throws IOException {
        MemStore store = new MemStore().put("main/db/2a/48/11~AAA/receipt.json", RECEIPT)
            .put("main/db/2a/48/11~AAA/guidSplunk-B/rawdata/journal.zst", "b")
            .put("fw/db/db_1709251199_1709251100_3/rawdata/journal.gz", "c")
            .put("fw/db/rb_1709251199_1709251100_3_G/rawdata/journal.gz", "c")
            .put("fw/db/db_1709251199_1709251100_3_G/rawdata/journal.gz", "c");
        List<BucketDiscovery.BucketRef> all = BucketDiscovery.discover(store, "volume", null, null, -1, -1).buckets();
        assertEquals(List.of("db_1709251199_1709251100_3", "db_1709251199_1709251100_3_G", "11~AAA"), all.stream().map(BucketDiscovery.BucketRef::bucketId).toList());
        // March only: the SmartStore bucket's receipt says January
        List<BucketDiscovery.BucketRef> march = BucketDiscovery.discover(store, "volume", null, null, 1709251000, -1).buckets();
        assertEquals(2, march.size());
        assertTrue(march.stream().allMatch(b -> b.index().equals("fw")));
        // nothing in range: no bucket, but the root exists
        BucketDiscovery.Listing none = BucketDiscovery.discover(store, "volume", null, null, 1800000000, -1);
        assertTrue(none.buckets().isEmpty());
        assertTrue(none.rootExists());
        assertFalse(BucketDiscovery.discover(new MemStore(), "volume", null, null, -1, -1).rootExists());
    }

    @Test
    void slicesInNumericOrder() throws IOException {
        MemStore store = new MemStore().put("idx/db/7~G/guidSplunk-X/rawdata/0", "a")
            .put("idx/db/7~G/guidSplunk-X/rawdata/1000", "b")
            .put("idx/db/7~G/guidSplunk-X/rawdata/200", "c");
        BucketDiscovery.BucketRef b = BucketDiscovery.discover(store, "v", null, null, -1, -1).buckets().get(0);
        assertEquals(List.of("idx/db/7~G/guidSplunk-X/rawdata/0", "idx/db/7~G/guidSplunk-X/rawdata/200", "idx/db/7~G/guidSplunk-X/rawdata/1000"), b.journalKeys());
        assertEquals(3, b.storedBytes());
    }

    @Test
    void indexFromLayout() {
        assertEquals("main", BucketDiscovery.indexFor("main/db/2a/48/11~AAA", "volume", null));
        assertEquals("frozen", BucketDiscovery.indexFor("db_1_2_3_G", "frozen", null));
        assertEquals("e2e_fs", BucketDiscovery.indexFor("db/db_1_2_3", "e2e_fs", null));
        assertEquals("web", BucketDiscovery.indexFor("2024/01/web/db_1_2_3", "a", java.util.regex.Pattern.compile("^[^/]+/[^/]+/([^/]+)/")));
        assertArrayEquals(new long[] { 1709251199, 1709251100 }, BucketDiscovery.nameRange("db_1709251199_1709251100_3_G"));
        assertNull(BucketDiscovery.nameRange("11~AAA"));
    }
}
