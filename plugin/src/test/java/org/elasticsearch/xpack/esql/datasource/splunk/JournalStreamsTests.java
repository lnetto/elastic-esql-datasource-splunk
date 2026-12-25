/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.junit.jupiter.api.Test;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** LZ4 frames built from bytes: a corrupt one is an IOException, never an unchecked exception. */
class JournalStreamsTests {

    /** An LZ4 frame header for 64 KiB blocks (no checksums, no content size), then the given bytes. */
    private static JournalBuilder frame() {
        return new JournalBuilder().int32(JournalStreams.LZ4_FRAME_MAGIC).bytes(0x60, 0x40, 0x82);
    }

    private static InputStream open(byte[] stored) throws IOException {
        return JournalStreams.decompress(new BufferedInputStream(new ByteArrayInputStream(stored)));
    }

    @Test
    void lz4FrameDecodes() throws IOException {
        byte[] stored = frame().int32(0x80000000 | 5)        // two uncompressed blocks, then the end mark
            .bytes("hello".getBytes(StandardCharsets.UTF_8))
            .int32(0x80000000 | 6)
            .bytes(" world".getBytes(StandardCharsets.UTF_8))
            .int32(0)
            .build();
        try (InputStream in = open(stored)) {
            assertEquals("hello world", new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void lz4UncompressedBlockLargerThanTheFrameAllowsIsCorrupt() throws IOException {
        int size = 64 * 1024 + 100;                          // within the worst-case bound of a compressed block
        byte[] stored = frame().int32(0x80000000 | size).bytes(new byte[size]).int32(0).build();
        try (InputStream in = open(stored)) {
            assertThrows(IOException.class, in::readAllBytes);
        }
    }

    @Test
    void lz4BlockThatDoesNotDecompressIsCorrupt() throws IOException {
        // one literal, then a match 65535 bytes back from the start of the output
        byte[] stored = frame().int32(9).bytes(0x1F, 'a', 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x00).int32(0).build();
        try (InputStream in = open(stored)) {
            assertThrows(IOException.class, in::readAllBytes);
        }
    }
}
