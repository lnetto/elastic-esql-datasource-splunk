/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

/**
 * Writes (decompressed) journals byte by byte for the decoder tests, well-formed or not. Events use the opcodes
 * without a hash and without an extension: 33 (metadata key {@code index << 2 | type >> 2}) or 41
 * ({@code index << 4 | type}).
 */
final class JournalBuilder {

    private final ByteArrayOutputStream out = new ByteArrayOutputStream();

    static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    JournalBuilder bytes(int... bytes) {
        for (int b : bytes) {
            out.write(b);
        }
        return this;
    }

    JournalBuilder bytes(byte[] bytes) {
        out.writeBytes(bytes);
        return this;
    }

    /** An unsigned LEB128 varint; takes all 64 bits. */
    JournalBuilder varint(long v) {
        while ((v & ~0x7FL) != 0) {
            out.write((int) (v & 0x7F) | 0x80);
            v >>>= 7;
        }
        out.write((int) v);
        return this;
    }

    JournalBuilder int32(int v) {
        return bytes(v & 0xFF, (v >>> 8) & 0xFF, (v >>> 16) & 0xFF, (v >>> 24) & 0xFF);
    }

    JournalBuilder header(int baseIndexTime) {
        return bytes(JournalDecoder.HEADER, 0, 0).int32(baseIndexTime);
    }

    /** A string-table entry: {@code opcode} is NEW_HOST, NEW_SOURCE, NEW_SOURCETYPE or NEW_STRING. */
    JournalBuilder string(int opcode, String s) {
        byte[] b = utf8(s);
        return bytes(opcode).varint(b.length).bytes(b);
    }

    /** Makes host, source and sourcetype (1-based table indexes) and the base event time current. */
    JournalBuilder state(int host, int source, int sourcetype, int baseEventTime) {
        return bytes(31).varint(host).varint(source).varint(sourcetype).int32(baseEventTime);
    }

    /** One metadata entry of an opcode-33 event. */
    static JournalBuilder meta33(long keyIndex, int type, long... values) {
        JournalBuilder m = new JournalBuilder().varint(keyIndex << 2 | type >> 2);
        for (long v : values) {
            m.varint(v);
        }
        return m;
    }

    /** One metadata entry of an opcode-41 event. */
    static JournalBuilder meta41(long keyIndex, int type, long... values) {
        JournalBuilder m = new JournalBuilder().varint(keyIndex << 4 | type);
        for (long v : values) {
            m.varint(v);
        }
        return m;
    }

    JournalBuilder event(int opcode, long indexTimeDiff, long subSeconds, String raw, JournalBuilder... metas) {
        return event(opcode, indexTimeDiff, subSeconds, metas.length, utf8(raw), metas);
    }

    /** An event whose declared metadata count need not match the entries written. */
    JournalBuilder event(int opcode, long indexTimeDiff, long subSeconds, long metaCount, byte[] raw, JournalBuilder... metas) {
        JournalBuilder body = new JournalBuilder().bytes(new byte[8]).varint(0).varint(0).varint(indexTimeDiff).varint(subSeconds);
        body.varint(metaCount);
        for (JournalBuilder m : metas) {
            body.bytes(m.build());
        }
        body.bytes(raw);
        byte[] b = body.build();
        return bytes(opcode).varint(b.length).bytes(b);
    }

    byte[] build() {
        return out.toByteArray();
    }
}
