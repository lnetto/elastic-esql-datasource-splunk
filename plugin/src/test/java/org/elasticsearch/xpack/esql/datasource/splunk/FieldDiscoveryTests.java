/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.common.logging.LogConfigurator;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.xpack.esql.datasource.splunk.JournalBuilder.meta33;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Field names sampled from journals: what a real index has is kept, what only a hostile journal has is not. */
class FieldDiscoveryTests {

    static {
        // Elasticsearch classes log; outside a node, logging needs setting up first
        LogConfigurator.configureESLogging();
    }

    /** A journal of one event that carries every name as an indexed field. */
    static byte[] journalWithFields(List<String> names) {
        JournalBuilder journal = new JournalBuilder();
        JournalBuilder[] metas = new JournalBuilder[names.size()];
        for (int i = 0; i < names.size(); i++) {
            journal.string(JournalDecoder.NEW_STRING, names.get(i));
            metas[i] = meta33(i + 1, JournalDecoder.TYPE_UNSIGNED, 1);
        }
        return journal.event(33, 0, 0, "raw", metas).build();
    }

    private static Set<String> sample(List<String> names) throws IOException {
        BucketDiscoveryTests.MemStore store = new BucketDiscoveryTests.MemStore().put(
            "idx/db/db_2_1_0/rawdata/journal",
            journalWithFields(names)
        );
        return FieldDiscovery.sample(store, BucketDiscovery.discover(store, "volume", null, null, -1, -1).buckets());
    }

    private static List<String> names(int count, int length) {
        List<String> names = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            String n = "f" + i + ".";
            names.add(n + "x".repeat(length - n.length()));
        }
        return names;
    }

    @Test
    void anIndexWithThousandsOfFieldsKeepsThemAll() throws IOException {
        // Splunk's own _introspection index: 6,379 names of up to 193 bytes in one bucket (Splunk 10.x)
        List<String> real = names(6_379, 193);
        assertEquals(Set.copyOf(real), sample(real));
    }

    @Test
    void theNumberOfNamesIsLimited() throws IOException {
        assertEquals(20_000, sample(names(20_050, 12)).size());
    }

    @Test
    void anOverlongNameIsNotAColumn() throws IOException {
        List<String> names = List.of("user", "y".repeat(1025), "z".repeat(1024), "");
        assertEquals(Set.of("user", "z".repeat(1024)), sample(names));
    }

    @Test
    void theNamesTogetherAreLimited() throws IOException {
        Set<String> kept = sample(names(6_000, 1_000));      // 6 MB of names
        long bytes = kept.stream().mapToLong(String::length).sum();
        assertTrue(bytes <= 4L * 1024 * 1024, bytes + " bytes of names");
        assertFalse(kept.isEmpty());
    }
}
