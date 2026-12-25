/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;

import static org.elasticsearch.xpack.esql.datasource.splunk.JournalBuilder.meta33;
import static org.elasticsearch.xpack.esql.datasource.splunk.JournalDecoder.NEW_HOST;
import static org.elasticsearch.xpack.esql.datasource.splunk.JournalDecoder.NEW_STRING;
import static org.elasticsearch.xpack.esql.datasource.splunk.JournalDecoder.TYPE_LEN_OFFSET;
import static org.elasticsearch.xpack.esql.datasource.splunk.JournalDecoder.TYPE_UNSIGNED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The decoder's memory limits: a journal is refused as corrupt for what it claims, before anything is allocated for
 * the claim. No test here needs more than a few megabytes.
 */
class JournalDecoderLimitsTests {

    private static final int MIB = 1024 * 1024;

    private static JournalDecoder decoder(byte[] journal) {
        return new JournalDecoder(new ByteArrayInputStream(journal), true);
    }

    private static void assertCorrupt(byte[] journal) {
        try (JournalDecoder d = decoder(journal)) {
            JournalDecoder.Event e = new JournalDecoder.Event();
            assertThrows(JournalDecoder.CorruptJournalException.class, () -> {
                while (d.next(e)) {
                    // drain
                }
            });
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    /** {@code count} repeats of {@code unit}, without holding them all. */
    private static InputStream repeat(byte[] unit, long count) {
        return new InputStream() {
            private long at;

            @Override
            public int read() {
                return at >= unit.length * count ? -1 : unit[(int) (at++ % unit.length)] & 0xFF;
            }

            @Override
            public int read(byte[] b, int off, int len) {
                int n = 0;
                for (int c; n < len && (c = read()) >= 0; n++) {
                    b[off + n] = (byte) c;
                }
                return n == 0 && len > 0 ? -1 : n;
            }
        };
    }

    @Test
    void stringEntryLongerThanTheLimitIsCorrupt() {
        // six bytes that used to cost a 256 MiB array before the first byte of the string was read
        assertCorrupt(new JournalBuilder().bytes(NEW_STRING).varint(256L * MIB).build());
        assertCorrupt(new JournalBuilder().bytes(NEW_HOST).varint(MIB + 1).build());
        assertCorrupt(new JournalBuilder().bytes(NEW_HOST).varint(-1L).build());
    }

    @Test
    void stringEntryAtTheLimitDecodes() throws IOException {
        byte[] name = new byte[MIB];
        Arrays.fill(name, (byte) 'n');
        byte[] journal = new JournalBuilder().bytes(NEW_STRING)
            .varint(name.length)
            .bytes(name)
            .state(0, 0, 0, 1_700_000_000)
            .event(33, 0, 0, "raw", meta33(1, TYPE_UNSIGNED, 7))
            .build();
        try (JournalDecoder d = decoder(journal)) {
            JournalDecoder.Event e = new JournalDecoder.Event();
            assertTrue(d.next(e));
            assertEquals(MIB, e.fields.get(0).length);
            assertFalse(d.next(e));
        }
    }

    @Test
    void stringTableHoldsALimitedNumberOfEntries() throws IOException {
        byte[] emptyHost = { NEW_HOST, 0 };
        try (JournalDecoder d = new JournalDecoder(repeat(emptyHost, 4_000_000), true)) {
            assertFalse(d.next(new JournalDecoder.Event()));        // exactly at the limit: fine
        }
        try (JournalDecoder d = new JournalDecoder(repeat(emptyHost, 4_000_001), true)) {
            assertThrows(JournalDecoder.CorruptJournalException.class, () -> d.next(new JournalDecoder.Event()));
        }
    }

    @Test
    void stringTablesHoldALimitedNumberOfBytes() throws IOException {
        String s = "s".repeat(400);
        byte[] journal = new JournalBuilder().string(NEW_HOST, s)
            .string(JournalDecoder.NEW_SOURCE, s)
            .string(NEW_STRING, s)
            .string(NEW_STRING, s)
            .build();
        try (JournalDecoder d = new JournalDecoder(new ByteArrayInputStream(journal), true, 1_600)) {
            assertFalse(d.next(new JournalDecoder.Event()));
        }
        try (JournalDecoder d = new JournalDecoder(new ByteArrayInputStream(journal), true, 1_599)) {
            assertThrows(JournalDecoder.CorruptJournalException.class, () -> d.next(new JournalDecoder.Event()));
        }
        // the strings only indexed fields refer to are not kept when no field is read
        try (JournalDecoder d = new JournalDecoder(new ByteArrayInputStream(journal), false, 800)) {
            assertFalse(d.next(new JournalDecoder.Event()));
        }
    }

    @Test
    void eventLengthThatIsOnlyClaimedAllocatesNothing() throws IOException {
        // claims a 32 MiB event and delivers 100 KiB of it
        byte[] journal = new JournalBuilder().bytes(33).varint(32L * MIB).bytes(new byte[100 * 1024]).build();
        try (JournalDecoder d = decoder(journal)) {
            JournalDecoder.Event e = new JournalDecoder.Event();
            assertThrows(EOFException.class, () -> d.next(e));
            assertTrue(e.raw.length <= MIB, "allocated " + e.raw.length + " bytes for a claimed length");
        }
    }

    @Test
    void largeEventDecodesAndTheBufferIsReused() throws IOException {
        byte[] raw = new byte[3 * MIB + 17];
        Arrays.fill(raw, (byte) 'x');
        raw[raw.length - 1] = '!';
        byte[] journal = new JournalBuilder().state(0, 0, 0, 1_700_000_000)
            .event(33, 0, 0, 0, raw)
            .event(33, 0, 0, "small")
            .build();
        try (JournalDecoder d = decoder(journal)) {
            JournalDecoder.Event e = new JournalDecoder.Event();
            assertTrue(d.next(e));
            assertEquals(raw.length, e.rawLength);
            assertEquals('x', e.raw[0]);
            assertEquals('!', e.raw[raw.length - 1]);
            byte[] buffer = e.raw;
            assertTrue(buffer.length <= 2 * raw.length);
            assertTrue(d.next(e));
            assertEquals("small", e.rawString());
            assertTrue(buffer == e.raw);
        }
    }

    @Test
    void eventDeclaringTooManyFieldsIsCorrupt() {
        assertCorrupt(new JournalBuilder().bytes(33).varint(1000).bytes(new byte[8]).varint(0).varint(0).varint(0).varint(0)
            .varint(1_000_001).build());
        assertCorrupt(new JournalBuilder().bytes(33).varint(1000).bytes(new byte[8]).varint(0).varint(0).varint(0).varint(0)
            .varint(-1L).build());
    }

    @Test
    void eventWithManyFieldsDecodes() throws IOException {
        // Splunk's own _introspection events carry over 2,000 indexed fields each
        JournalBuilder[] metas = new JournalBuilder[5_000];
        Arrays.fill(metas, meta33(1, TYPE_LEN_OFFSET, 3, 0));
        byte[] journal = new JournalBuilder().string(NEW_STRING, "f").event(33, 0, 0, "raw", metas).build();
        try (JournalDecoder d = decoder(journal)) {
            JournalDecoder.Event e = new JournalDecoder.Event();
            assertTrue(d.next(e));
            assertEquals(10_000, e.fields.size());
            assertEquals("raw", new String(e.fields.get(9_999), java.nio.charset.StandardCharsets.UTF_8));
        }
    }

    @Test
    void fieldsThatCopyTooMuchOfTheEventAreCorrupt() {
        // 65 fields that each are the whole 1 MiB event: 65 MiB of copies from a 1 MiB journal
        byte[] raw = new byte[MIB];
        JournalBuilder[] metas = new JournalBuilder[65];
        Arrays.fill(metas, meta33(1, TYPE_LEN_OFFSET, raw.length, 0));
        assertCorrupt(new JournalBuilder().string(NEW_STRING, "f").event(33, 0, 0, metas.length, raw, metas).build());
    }

    @Test
    void lengthsBeyondSixtyThreeBitsAreCorrupt() {
        // a private record and an event extension skip a varint's worth of bytes; these used to skip none
        assertCorrupt(new JournalBuilder().bytes(JournalDecoder.PRIVATE).varint(-1L).build());
        assertCorrupt(new JournalBuilder().bytes(37).varint(1000).varint(-1L).bytes(new byte[8]).varint(0).varint(0).varint(0)
            .varint(0).varint(0).bytes(new byte[2000]).build());
    }
}
