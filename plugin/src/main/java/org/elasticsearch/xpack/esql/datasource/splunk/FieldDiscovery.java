/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Finds the indexed-field names a dataset carries (what the Python decoder emits as {@code fields}),
 * by decoding events from a few buckets of each index (a volume can hold many indexes with
 * unrelated fields). ES|QL has no map type, so each name becomes its own keyword column, {@code splunk.fields.<name>}; a
 * name that only appears outside the sample can still be added with the {@code fields} setting.
 */
final class FieldDiscovery {

    private static final Logger LOGGER = LogManager.getLogger(FieldDiscovery.class);

    static final int MAX_INDEXES = 32;
    static final int BUCKETS_PER_INDEX = 8;
    static final int MAX_EVENTS_PER_BUCKET = 20_000;
    /** Stop reading a bucket once this many events in a row added no new field name. */
    static final int STOP_AFTER_NOTHING_NEW = 5_000;
    /**
     * Every name becomes a column and stays in the node's field cache, and whoever can write a journal chooses them.
     * Splunk's own _introspection index, the widest we know, has 6,379 names of up to 193 bytes (0.3 MB) in a bucket.
     * Sampling stops at the limit; a longer name is not a column. The {@code fields} setting can still name either.
     */
    static final int MAX_NAMES = 20_000;
    static final int MAX_NAME_BYTES = 1024;
    static final long MAX_TOTAL_NAME_BYTES = 4L * 1024 * 1024;

    private FieldDiscovery() {}

    /**
     * Sorted, so the schema doesn't reshuffle when a newer bucket changes first-seen order.
     * Samples the {@link #BUCKETS_PER_INDEX} <b>largest</b> buckets of each index: size tracks
     * sourcetype variety, while the newest buckets are often tiny stragglers (BOTSv3's newest three
     * hold 1, 29 and 2 events of one sourcetype each). Within a bucket, forwarders send file by file,
     * so a CSV after a JSON file only shows up thousands of events in; hence the per-bucket depth.
     */
    static Set<String> sample(BucketStore store, List<BucketDiscovery.BucketRef> buckets) throws IOException {
        Names names = new Names();
        Map<String, List<BucketDiscovery.BucketRef>> byIndex = new LinkedHashMap<>();
        for (BucketDiscovery.BucketRef b : buckets) {
            if (b.journalKeys().isEmpty() == false && (byIndex.containsKey(b.index()) || byIndex.size() < MAX_INDEXES)) {
                byIndex.computeIfAbsent(b.index(), k -> new ArrayList<>()).add(b);
            }
        }
        for (List<BucketDiscovery.BucketRef> perIndex : byIndex.values()) {
            perIndex.sort(Comparator.comparingLong(BucketDiscovery.BucketRef::storedBytes).reversed());
            for (BucketDiscovery.BucketRef b : perIndex.subList(0, Math.min(BUCKETS_PER_INDEX, perIndex.size()))) {
                if (names.full == false) {
                    sampleBucket(store, b, names);
                }
            }
        }
        if (names.full) {
            LOGGER.warn(
                "stopped sampling Splunk field names at [{}] after {} names; name others with the [fields] setting",
                store.describe(),
                names.sorted.size()
            );
        }
        return names.sorted;
    }

    /** The names found so far, within the limits. */
    private static final class Names {
        final Set<String> sorted = new TreeSet<>();
        private long bytes;
        boolean full;

        /** True when the name is new and was kept. */
        boolean add(byte[] utf8) {
            if (utf8.length == 0 || utf8.length > MAX_NAME_BYTES || full) {
                return false;
            }
            String name = new String(utf8, StandardCharsets.UTF_8);
            if (sorted.contains(name)) {
                return false;
            }
            if (sorted.size() >= MAX_NAMES || bytes + utf8.length > MAX_TOTAL_NAME_BYTES) {
                full = true;
                return false;
            }
            bytes += utf8.length;
            return sorted.add(name);
        }
    }

    /**
     * A bucket that can't be read is a storage problem and fails the query; one that can't be decoded only loses its
     * field names here, so that a query whose filter skips it still runs. Reading it fails the query with the details.
     */
    private static void sampleBucket(BucketStore store, BucketDiscovery.BucketRef b, Names names) throws IOException {
        try {
            decodeNames(store, b, names);
        } catch (BucketStore.StoreException e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            LOGGER.warn("skipping Splunk bucket [{}] while sampling field names: {}", b.journalDir(), e.toString());
        }
    }

    private static void decodeNames(BucketStore store, BucketDiscovery.BucketRef b, Names names) throws IOException {
        try (InputStream in = JournalStreams.open(store::open, b.journalKeys()); JournalDecoder d = new JournalDecoder(in, true)) {
            JournalDecoder.Event e = new JournalDecoder.Event();
            int lastNew = 0;
            for (int n = 0; n < MAX_EVENTS_PER_BUCKET && n - lastNew < STOP_AFTER_NOTHING_NEW && names.full == false && d.next(e); n++) {
                for (int i = 0; i < e.fields.size(); i += 2) {
                    if (names.add(e.fields.get(i))) {
                        lastNew = n;
                    }
                }
            }
        }
    }
}
