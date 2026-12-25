/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.datasource.splunk.JournalBuilder.meta33;
import static org.elasticsearch.xpack.esql.datasource.splunk.JournalBuilder.meta41;
import static org.elasticsearch.xpack.esql.datasource.splunk.JournalDecoder.NEW_HOST;
import static org.elasticsearch.xpack.esql.datasource.splunk.JournalDecoder.NEW_SOURCE;
import static org.elasticsearch.xpack.esql.datasource.splunk.JournalDecoder.NEW_SOURCETYPE;
import static org.elasticsearch.xpack.esql.datasource.splunk.JournalDecoder.NEW_STRING;
import static org.elasticsearch.xpack.esql.datasource.splunk.JournalDecoder.TYPE_LEN_OFFSET;
import static org.elasticsearch.xpack.esql.datasource.splunk.JournalDecoder.TYPE_NEGATIVE;
import static org.elasticsearch.xpack.esql.datasource.splunk.JournalDecoder.TYPE_STRING;
import static org.elasticsearch.xpack.esql.datasource.splunk.JournalDecoder.TYPE_UNSIGNED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Journals built from bytes: what a well-formed one decodes to, and what a hostile one is refused for. */
class JournalDecoderTests {

    private static JournalDecoder decoder(byte[] journal) {
        return new JournalDecoder(new ByteArrayInputStream(journal), true);
    }

    /** host h1, source /var/log/a, sourcetype st, and the strings user (1), alice (2), status (3), zone (4). */
    private static JournalBuilder preamble() {
        return new JournalBuilder().header(1_700_000_100)
            .string(NEW_HOST, "host::h1")
            .string(NEW_SOURCE, "source::/var/log/a")
            .string(NEW_SOURCETYPE, "sourcetype::st")
            .string(NEW_STRING, "user")
            .string(NEW_STRING, "alice")
            .string(NEW_STRING, "status")
            .string(NEW_STRING, "zone")
            .state(1, 1, 1, 1_700_000_000);
    }

    private static List<String> fields(JournalDecoder.Event e) {
        List<String> out = new ArrayList<>();
        for (byte[] f : e.fields) {
            out.add(new String(f, StandardCharsets.UTF_8));
        }
        return out;
    }

    @Test
    void wellFormedJournalDecodes() throws IOException {
        byte[] journal = preamble().bytes(JournalDecoder.PAD, JournalDecoder.PAD)
            .event(
                33,
                5,
                11,                                         // .5 s
                "status=200 user=alice",
                meta33(1, TYPE_STRING, 2),                  // user -> "alice" from the string table
                meta33(3, TYPE_UNSIGNED, 200),              // status -> 200
                meta33(1, TYPE_LEN_OFFSET, 5, 16)           // user -> _raw[16, 21)
            )
            .bytes(JournalDecoder.HASH_SLICE)
            .bytes(new byte[JournalDecoder.HASH_SLICE_BYTES])
            .event(41, 0xFFFFFFFFL, 0, "second", meta41(4, TYPE_NEGATIVE, 240))
            .build();
        try (JournalDecoder d = decoder(journal)) {
            JournalDecoder.Event e = new JournalDecoder.Event();
            assertTrue(d.next(e));
            assertEquals("status=200 user=alice", e.rawString());
            assertEquals(1_700_000_000_500L, e.timeMillis);
            assertEquals(500_000, e.subsecondMicros);
            assertEquals(1_700_000_105L, e.indexTimeSeconds);
            assertEquals("h1", new String(e.host, StandardCharsets.UTF_8));
            assertEquals("/var/log/a", new String(e.source, StandardCharsets.UTF_8));
            assertEquals("st", new String(e.sourcetype, StandardCharsets.UTF_8));
            assertEquals(List.of("user", "alice", "status", "200", "user", "alice"), fields(e));

            assertTrue(d.next(e));
            assertEquals("second", e.rawString());
            assertEquals(1_700_000_000_000L, e.timeMillis);
            assertEquals(1_700_000_099L, e.indexTimeSeconds);   // indexed one second before the header's base time
            assertEquals(List.of("zone", "-240"), fields(e));

            assertFalse(d.next(e));
            assertEquals(journal.length, d.position());
        }
    }

    @Test
    void fieldsAreNotDecodedUnlessAsked() throws IOException {
        byte[] journal = preamble().event(33, 0, 0, "raw", meta33(1, TYPE_STRING, 2)).build();
        try (JournalDecoder d = new JournalDecoder(new ByteArrayInputStream(journal), false)) {
            JournalDecoder.Event e = new JournalDecoder.Event();
            assertTrue(d.next(e));
            assertEquals("raw", e.rawString());
            assertEquals("h1", new String(e.host, StandardCharsets.UTF_8));
            assertTrue(e.fields.isEmpty());
            assertFalse(d.next(e));
        }
    }

    /**
     * A (length, offset) field whose sum overflows a long. With offset 2^62 and length 2^62 + 5 the sum is negative,
     * so it passed {@code off + len <= rawLength}, and the int casts then copied _raw[0, 5). The same hole with length
     * 2^62 + 0x7FFFFFF7 asked for a 2 GiB array per field.
     */
    @Test
    void sliceWhoseEndOverflowsIsOutOfRange() throws IOException {
        long big = 1L << 62;
        byte[] journal = preamble().event(
            33,
            0,
            0,
            "hello world",
            meta33(1, TYPE_LEN_OFFSET, big + 5, big),
            meta33(3, TYPE_LEN_OFFSET, 5, 6),
            meta33(4, TYPE_LEN_OFFSET, 5, 7),               // one byte past the end
            meta33(4, TYPE_LEN_OFFSET, -1L, 0),             // length 2^64 - 1
            meta33(4, TYPE_LEN_OFFSET, 1, -1L)
        ).build();
        try (JournalDecoder d = decoder(journal)) {
            JournalDecoder.Event e = new JournalDecoder.Event();
            assertTrue(d.next(e));
            assertEquals(List.of("user", "", "status", "world", "zone", "", "zone", "", "zone", ""), fields(e));
        }
    }
}
