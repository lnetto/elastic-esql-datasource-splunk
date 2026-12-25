/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.jupiter.api.Test;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** How a journal that fails while it is read reaches the user. */
class JournalCursorTests {

    static {
        // Elasticsearch classes log; outside a node, logging needs setting up first
        LogConfigurator.configureESLogging();
    }

    private static final StoragePath PATH = StoragePath.of("splunkfs:///mnt/splunk/idx/db/db_2_1_0/rawdata/journal.splunk");

    /** A cursor that projects no column, so it needs no block factory. */
    private static JournalCursor cursor(InputStream journal) {
        return new JournalCursor(
            decodeFields -> new JournalDecoder(journal, decodeFields),
            PATH,
            "idx",
            "db_2_1_0",
            List.of(),
            null,
            10,
            -1,
            BucketDiscovery.UNKNOWN,
            BucketDiscovery.UNKNOWN,
            null
        );
    }

    private static InputStream throwing(RuntimeException e) {
        return new InputStream() {
            @Override
            public int read() {
                throw e;
            }
        };
    }

    @Test
    void uncheckedExceptionFromACorruptJournalIsADecodeError() {
        JournalCursor cursor = cursor(throwing(new ArrayIndexOutOfBoundsException("Index 70000 out of bounds for length 65536")));
        ExternalClientException e = assertThrows(ExternalClientException.class, cursor::hasNext);
        assertTrue(e.getMessage().contains("does not decode at offset 0"), e.getMessage());
        assertTrue(e.getMessage().contains("Index 70000 out of bounds"), e.getMessage());
    }

    @Test
    void lz4BlockThatDoesNotDecompressIsADecodeError() throws Exception {
        byte[] stored = new JournalBuilder().int32(JournalStreams.LZ4_FRAME_MAGIC)
            .bytes(0x60, 0x40, 0x82)
            .int32(9)
            .bytes(0x1F, 'a', 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x00)
            .build();
        JournalCursor cursor = cursor(JournalStreams.decompress(new BufferedInputStream(new ByteArrayInputStream(stored))));
        ExternalClientException e = assertThrows(ExternalClientException.class, cursor::hasNext);
        assertTrue(e.getMessage().contains("does not decode"), e.getMessage());
    }

    @Test
    void storageErrorStaysAStorageError() {
        RuntimeException storage = CompatErrors.storage(PATH, 403, "Failed to read Splunk journal [x]: HTTP 403");
        JournalCursor cursor = cursor(throwing(storage));
        RuntimeException e = assertThrows(RuntimeException.class, cursor::hasNext);
        assertTrue(e == storage);
        assertFalse(e.getMessage().contains("does not decode"));
    }
}
