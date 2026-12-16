/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.common.logging.LogConfigurator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Listing a bucket tree as one file per bucket, and reading a bucket's journal back, on a real filesystem. */
class SplunkStorageProviderTests {

    static {
        // Elasticsearch classes log; outside a node, logging needs setting up first
        LogConfigurator.configureESLogging();
    }

    @TempDir
    Path dir;

    private void write(String rel, String content) throws IOException {
        Path p = dir.resolve(rel);
        Files.createDirectories(p.getParent());
        Files.writeString(p, content);
    }

    private static List<StorageEntry> list(SplunkStorageProvider provider, String prefix) throws IOException {
        List<StorageEntry> out = new ArrayList<>();
        try (StorageIterator it = provider.listObjects(StoragePath.of(prefix), true)) {
            it.forEachRemaining(out::add);
        }
        return out;
    }

    private static String read(StorageObject o, long position, long length) throws IOException {
        try (InputStream in = o.newStream(position, length)) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private String root() {
        return "splunkfs://" + dir.toAbsolutePath();
    }

    @Test
    void oneEntryPerBucketNamedAfterItsJournalDirectory() throws IOException {
        write("idx/db/db_1709251199_1709251100_3/rawdata/journal.zst", "zstd-bytes");
        write("idx/db/db_1709251199_1709251100_3/1234.tsidx", "x");
        write("idx/db/db_1706745599_1706745500_2/rawdata/journal.gz", "gz");
        write("idx/db/7~G/guidSplunk-X/rawdata/0", "abc");
        write("idx/db/7~G/guidSplunk-X/rawdata/3", "defg");
        SplunkStorageProvider provider = new SplunkStorageProvider(Map.of());
        List<StorageEntry> entries = list(provider, root() + "/");
        List<String> paths = entries.stream().map(e -> e.path().toString()).sorted().toList();
        assertEquals(
            List.of(
                root() + "/idx/db/7~G/guidSplunk-X/rawdata/journal.splunk",
                root() + "/idx/db/db_1706745599_1706745500_2/rawdata/journal.splunk",
                root() + "/idx/db/db_1709251199_1709251100_3/rawdata/journal.splunk"
            ),
            paths
        );
        StorageEntry sliced = entries.stream().filter(e -> e.path().toString().contains("7~G")).findFirst().orElseThrow();
        assertEquals(7, sliced.length(), "the slices' total");
        assertTrue(sliced.lastModified().toEpochMilli() > 0);

        // read back on a "data node": the stored journal, slices end to end, any range of it
        StorageObject o = provider.newObject(sliced.path(), sliced.length(), sliced.lastModified());
        assertEquals("abcdefg", read(o, 0, -1));
        assertEquals("cdef", read(o, 2, 4));
        assertEquals("fg", read(o, 5, -1));
        assertTrue(o.exists());
        StorageObject whole = provider.newObject(StoragePath.of(root() + "/idx/db/db_1709251199_1709251100_3/rawdata/journal.splunk"));
        assertEquals(10, whole.length());
        assertEquals("zstd-bytes", read(whole, 0, -1));
    }

    @Test
    void earliestLatestThatLeaveNothingListOneEmptyFile() throws IOException {
        write("idx/db/db_1709251199_1709251100_3/rawdata/journal.zst", "z");
        SplunkStorageProvider provider = new SplunkStorageProvider(Map.of("earliest", "2030-01-01T00:00:00Z"));
        List<StorageEntry> entries = list(provider, root() + "/");
        assertEquals(1, entries.size());
        assertEquals(SplunkStorageProvider.NO_BUCKETS, entries.get(0).path().objectName());
        assertEquals(0, entries.get(0).length());
        StorageObject o = provider.newObject(entries.get(0).path(), 0, entries.get(0).lastModified());
        assertTrue(((SplunkStorageProvider.JournalObject) o).isPlaceholder());
        assertEquals("", read(o, 0, -1));
    }

    @Test
    void anEmptyDirectoryIsNoRowsAMissingOneAnError() throws IOException {
        Files.createDirectories(dir.resolve("empty/db"));
        SplunkStorageProvider provider = new SplunkStorageProvider(Map.of());
        assertEquals(SplunkStorageProvider.NO_BUCKETS, list(provider, root() + "/empty/").get(0).path().objectName());
        RuntimeException e = assertThrows(RuntimeException.class, () -> list(provider, root() + "/missing/"));
        assertTrue(e.getMessage().contains("is not a directory"), e.getMessage());
    }

    @Test
    void aDirectoryResourceIsRefusedWithTheFix() {
        SplunkStorageProvider provider = new SplunkStorageProvider(Map.of());
        StorageObject o = provider.newObject(StoragePath.of(root() + "/idx"));
        RuntimeException e = assertThrows(RuntimeException.class, o::exists);
        assertTrue(e.getMessage().contains("/idx/**"), e.getMessage());
    }

    @Test
    void aJournalThatIsGoneDoesNotExist() throws IOException {
        SplunkStorageProvider provider = new SplunkStorageProvider(Map.of());
        assertFalse(provider.newObject(StoragePath.of(root() + "/idx/db/db_1_1_1/rawdata/journal.splunk")).exists());
    }
}
