/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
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
        /** Every key opened, in order. */
        final List<String> opened = new ArrayList<>();

        MemStore put(String key, String content) {
            return put(key, content.getBytes(StandardCharsets.UTF_8));
        }

        MemStore put(String key, byte[] content) {
            objects.put(key, content);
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
            opened.add(key);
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

    /** Real SmartStore paths: the hash directories are the first four hex digits of sha1("<id>~<guid>"). */
    private static final String GUID = "3634C173-9F7B-56F9-8BE7-97D480BE777B";

    @Test
    void smartStoreHashDirectoryNamedDb() {
        // sha1("315~<GUID>") starts with db95: the old scan took the outer db/ for the index directory
        assertEquals("botsv3", BucketDiscovery.indexFor("botsv3/db/db/95/315~" + GUID, "volume", null));
        // Splunk's own example (Hurricane Labs, Splunk 7.3): sha1("3~ABE42D9B-...") starts with 00b9
        assertEquals("_internal", BucketDiscovery.indexFor("_internal/db/00/b9/3~ABE42D9B-B567-46D9-8773-73D389146EDD", "standalone", null));
    }

    @Test
    void smartStoreIndexIgnoresWhatIsAboveIt() {
        String bucket = "db/db/95/315~" + GUID;
        assertEquals("botsv3", BucketDiscovery.indexFor("botsv3/" + bucket, "volume", null));
        assertEquals("botsv3", BucketDiscovery.indexFor("prod/us-east/splunk/volume/botsv3/" + bucket, "x", null));
        assertEquals("botsv3", BucketDiscovery.indexFor("db/botsv3/" + bucket, "x", null), "a prefix directory named db");
        assertEquals("botsv3", BucketDiscovery.indexFor(bucket, "botsv3", null), "resource at the index directory");
        assertEquals("db", BucketDiscovery.indexFor("db/" + bucket, "volume", null), "an index named db");
    }

    @Test
    void smartStoreLookalikesFallBackToTheGeneralRules() {
        // hash directories that don't match the id's sha1 (as in hand-made fixtures): the general rules, as before
        assertEquals("main", BucketDiscovery.indexFor("main/db/2a/48/11~AAA", "volume", null));
        assertEquals("idx", BucketDiscovery.indexFor("idx/db/7~G", "v", null));
        // index_pattern still wins
        assertEquals("custom", BucketDiscovery.indexFor("custom/archive/db/db/95/315~" + GUID, "v", java.util.regex.Pattern.compile("^([^/]+)/")));
    }

    @Test
    void discoveryAndReaderAgreeOnTheIndex() throws IOException {
        String dir = "smartstore/botsv3/db/db/95/315~" + GUID;
        MemStore store = new MemStore().put(dir + "/guidSplunk-" + GUID + "/rawdata/journal.gz", "j")
            .put("smartstore/botsv3/db/01/51/314~" + GUID + "/guidSplunk-" + GUID + "/rawdata/journal.gz", "j");
        List<BucketDiscovery.BucketRef> all = BucketDiscovery.discover(store, "volume", null, null, -1, -1).buckets();
        assertEquals(2, all.size());
        assertTrue(all.stream().allMatch(b -> b.index().equals("botsv3")), all.toString());
    }

    @Test
    void oversizedReceiptIsIgnoredWithoutFetchingIt() throws IOException {
        String key = "main/db/2a/48/11~AAA/receipt.json";
        // valid JSON saying January, like RECEIPT, but 2 MiB of it
        String receipt = "{\"manifest\":{\"path\":\"db_1706745600_1704067200_11_AAA\"},\"pad\":\"" + "x".repeat(2 * 1024 * 1024) + "\"}";
        MemStore store = new MemStore().put(key, receipt).put("main/db/2a/48/11~AAA/guidSplunk-B/rawdata/journal.zst", "b");
        // March only: without the receipt the bucket's range is unknown, so it stays
        List<BucketDiscovery.BucketRef> march = BucketDiscovery.discover(store, "volume", null, null, 1709251000, -1).buckets();
        assertEquals(1, march.size());
        assertEquals(BucketDiscovery.UNKNOWN, march.get(0).newest());
        assertFalse(store.opened.contains(key), "the listing gave its size");
        // read without a listing (bucket skipping at read time): the read itself stops at the limit
        assertNull(BucketDiscovery.readReceipt(store, key));
        assertArrayEquals(new long[] { 1706745600L, 1704067200L }, BucketDiscovery.receiptRange(BucketDiscovery.readReceipt(
            new MemStore().put(key, RECEIPT), key)));
    }

    @Test
    void digitRunsTooLongForALongAreNotRangesOrSlices() throws IOException {
        String huge = "9".repeat(25);
        MemStore store = new MemStore().put("idx/db/db_" + huge + "_1_5/rawdata/journal.gz", "a")
            .put("idx/db/db_1709251199_1709251100_3/rawdata/journal.gz", "b")
            .put("idx/db/7~G/guidSplunk-X/rawdata/0", "c")
            .put("idx/db/7~G/guidSplunk-X/rawdata/" + huge, "d");
        List<BucketDiscovery.BucketRef> buckets = BucketDiscovery.discover(store, "volume", null, null, -1, -1).buckets();
        assertEquals(List.of("db_1709251199_1709251100_3", "7~G", "db_" + huge + "_1_5"), buckets.stream().map(BucketDiscovery.BucketRef::bucketId).toList());
        assertEquals(List.of("idx/db/7~G/guidSplunk-X/rawdata/0"), buckets.get(1).journalKeys());
        assertEquals(BucketDiscovery.UNKNOWN, buckets.get(2).newest());
        assertEquals(BucketDiscovery.UNKNOWN, buckets.get(2).oldest());
        assertNull(BucketDiscovery.nameRange("db_" + huge + "_1_5"));
        assertNull(BucketDiscovery.receiptRange(Map.of("manifest", Map.of("path", "db_1_" + huge + "_5"))));
    }
}
