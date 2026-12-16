/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * {@link StorageProvider} for {@code splunkfs://} and {@code splunks3://}, through which Elasticsearch's file source
 * reads a dataset: every Splunk bucket is one "file", its journal.
 *
 * <p>{@link #listObjects} runs bucket discovery under the listed prefix (SmartStore copies and receipts, {@code rb_}
 * replicas, the {@code earliest}/{@code latest} time range by bucket name) and answers one entry per bucket, named
 * {@code <journal directory>/journal.splunk}: the bucket's {@code rawdata/} directory, or its own directory for a loose
 * journal. The entry's length and time are the stored journal's (the sum of its slices for a sliced SmartStore
 * journal). The {@code .splunk} extension is registered for the {@code splunk} format: Elasticsearch picks a file's
 * reader by its extension on some paths (9.5.4 resolves each listed file's schema that way). It is never a
 * compression extension, or the file source would decompress a {@code .gz} journal itself; {@link JournalStreams}
 * recognises the compression from the bytes instead.
 *
 * <p>{@link #newObject} turns such a name back into the stored journal, found by listing that one directory.
 */
public final class SplunkStorageProvider implements CompatStorageProvider {

    /** The virtual file name of a bucket's journal. */
    static final String JOURNAL = "journal" + SplunkFormatReader.EXTENSION;
    /** The one entry a root that exists but holds no bucket (in range) lists, so the query reads no rows, not fails. */
    static final String NO_BUCKETS = "no-buckets" + SplunkFormatReader.EXTENSION;

    static StorageProviderFactory factory() {
        return StorageProviderFactory.of(
            () -> new SplunkStorageProvider(Map.of()),
            config -> Configured.fromKnownSubset(config, config, SplunkConfig.STORAGE_KEYS),
            SplunkStorageProvider::new
        );
    }

    private final Map<String, Object> config;

    SplunkStorageProvider(Map<String, Object> config) {
        this.config = config == null ? Map.of() : config;
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        return newObject(path, -1, null);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return newObject(path, length, null);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        validateScheme(path);
        String name = path.objectName();
        if (NO_BUCKETS.equals(name)) {
            return new JournalObject(path, null, 0, Instant.EPOCH);
        }
        if (JOURNAL.equals(name) == false) {
            return new NotABucketTree(path);
        }
        return new JournalObject(path, config, length, lastModified);
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
        validateScheme(prefix);
        String root = SplunkConfig.rootOf(prefix.toString());
        SplunkConfig cfg = parse(prefix, root);
        BucketDiscovery.Listing listing;
        try (BucketStore store = cfg.openStore()) {
            listing = BucketDiscovery.discover(store, cfg);
        } catch (BucketStore.StoreException e) {
            throw CompatErrors.storage(prefix, e.status(), "Failed to list Splunk buckets at [" + root + "]: " + e.getMessage());
        } catch (IOException e) {
            throw CompatErrors.storage(prefix, 0, "Failed to list Splunk buckets at [" + root + "]: " + e);
        }
        String base = root.endsWith("/") ? root : root + "/";
        List<StorageEntry> entries = new ArrayList<>(listing.buckets().size());
        for (BucketDiscovery.BucketRef b : listing.buckets()) {
            String dir = b.journalDir();
            StoragePath path = StoragePath.of(base + (dir.isEmpty() ? "" : dir + "/") + JOURNAL);
            entries.add(new StorageEntry(path, b.storedBytes(), Instant.ofEpochMilli(b.lastModifiedMillis())));
        }
        if (entries.isEmpty()) {
            if (listing.rootExists() == false) {
                String hint = cfg.scheme().equals(SplunkConfig.FS_SCHEME)
                    ? " (a splunkfs root must exist on every node, be readable by Elasticsearch, and be under path.repo)"
                    : "";
                throw CompatErrors.storage(prefix, 404, "No Splunk buckets (rawdata/journal*) found at [" + root + "]" + hint);
            }
            // The root is there but no bucket is (an empty index, or earliest/latest leave none): zero rows, not an error.
            entries.add(new StorageEntry(StoragePath.of(base + NO_BUCKETS), 0, Instant.EPOCH));
        }
        Iterator<StorageEntry> it = entries.iterator();
        return new StorageIterator() {
            @Override
            public boolean hasNext() {
                return it.hasNext();
            }

            @Override
            public StorageEntry next() {
                return it.next();
            }

            @Override
            public void close() {}
        };
    }

    private SplunkConfig parse(StoragePath path, String location) {
        try {
            return SplunkConfig.parse(location, config);
        } catch (IllegalArgumentException e) {
            throw CompatErrors.misconfigured(path, e.getMessage());
        }
    }

    @Override
    public boolean exists(StoragePath path) throws IOException {
        return newObject(path).exists();
    }

    @Override
    public List<String> supportedSchemes() {
        return List.of(SplunkConfig.FS_SCHEME, SplunkConfig.S3_SCHEME);
    }

    @Override
    public boolean supportsStableMetadata() {
        // The schema comes from sampling the whole bucket tree, which grows as Splunk uploads buckets: don't let
        // Elasticsearch cache it under one journal's identity.
        return false;
    }

    @Override
    public void close() {}

    private static void validateScheme(StoragePath path) {
        String scheme = path.scheme().toLowerCase(Locale.ROOT);
        if (SplunkConfig.FS_SCHEME.equals(scheme) == false && SplunkConfig.S3_SCHEME.equals(scheme) == false) {
            throw new IllegalArgumentException("SplunkStorageProvider only supports splunkfs:// and splunks3://, got: " + scheme);
        }
    }

    /**
     * One bucket's journal: the stored {@code journal.zst|gz|lz4} (or uncompressed {@code journal}), or the numbered
     * slices of a SmartStore journal read end to end. Found on first use by listing the journal's directory.
     */
    static final class JournalObject implements CompatStorageObject {
        private final StoragePath path;
        private final Map<String, Object> config;
        private final long knownLength;
        private final Instant knownLastModified;
        private BucketStore store;
        private List<BucketStore.Entry> parts;

        JournalObject(StoragePath path, Map<String, Object> config, long knownLength, Instant knownLastModified) {
            this.path = path;
            this.config = config;
            this.knownLength = knownLength;
            this.knownLastModified = knownLastModified;
        }

        boolean isPlaceholder() {
            return config == null;
        }

        /** The stored objects making up the journal, in order; empty when the directory holds no journal. */
        private synchronized List<BucketStore.Entry> parts() throws IOException {
            if (parts == null) {
                if (isPlaceholder()) {
                    parts = List.of();
                    return parts;
                }
                String dir = path.toString().substring(0, path.toString().length() - JOURNAL.length() - 1);
                SplunkConfig cfg;
                try {
                    cfg = SplunkConfig.parse(dir, config);
                } catch (IllegalArgumentException e) {
                    throw CompatErrors.misconfigured(path, e.getMessage());
                }
                store = cfg.openStore();
                List<BucketStore.Entry> files = new ArrayList<>();
                try {
                    store.listDir(e -> {
                        if (e.key().startsWith("journal") || BucketStore.isDigits(e.key())) {
                            files.add(e);
                        }
                    });
                } catch (BucketStore.StoreException e) {
                    throw CompatErrors.storage(path, e.status(), "Failed to list Splunk journal [" + dir + "]: " + e.getMessage());
                }
                List<String> keys = BucketDiscovery.journalKeys(files);
                List<BucketStore.Entry> ordered = new ArrayList<>(keys.size());
                for (String k : keys) {
                    files.stream().filter(f -> f.key().equals(k)).findFirst().ifPresent(ordered::add);
                }
                parts = List.copyOf(ordered);
            }
            return parts;
        }

        @Override
        public InputStream newStream(long position, long length) throws IOException {
            List<BucketStore.Entry> p = parts();
            InputStream in = new PartsInputStream(store, p, path, Math.max(0, position));
            return length < 0 ? in : new BoundedInputStream(in, length);
        }

        @Override
        public long length() throws IOException {
            if (knownLength >= 0) {
                return knownLength;
            }
            long total = 0;
            for (BucketStore.Entry e : parts()) {
                total += Math.max(0, e.size());
            }
            return total;
        }

        @Override
        public Instant lastModified() throws IOException {
            if (knownLastModified != null) {
                return knownLastModified;
            }
            long latest = 0;
            for (BucketStore.Entry e : parts()) {
                latest = Math.max(latest, e.lastModifiedMillis());
            }
            return Instant.ofEpochMilli(latest);
        }

        @Override
        public boolean exists() throws IOException {
            return isPlaceholder() || parts().isEmpty() == false;
        }

        @Override
        public StoragePath path() {
            return path;
        }

        @Override
        public String toString() {
            return "SplunkJournal[" + path + "]";
        }
    }

    /** The stored parts of a journal from {@code position} on, opening one part at a time. */
    private static final class PartsInputStream extends InputStream {
        private final BucketStore store;
        private final Iterator<BucketStore.Entry> parts;
        private final StoragePath path;
        private long skip;
        private InputStream current;

        PartsInputStream(BucketStore store, List<BucketStore.Entry> parts, StoragePath path, long position) {
            this.store = store;
            this.parts = parts.iterator();
            this.path = path;
            this.skip = position;
        }

        /** The next part with bytes left to read, or false at the end. */
        private boolean advance() throws IOException {
            while (current == null) {
                if (parts.hasNext() == false) {
                    return false;
                }
                BucketStore.Entry e = parts.next();
                if (e.size() >= 0 && skip >= e.size()) {
                    skip -= e.size();
                    continue;
                }
                try {
                    current = store.open(e.key(), skip);
                } catch (BucketStore.StoreException ex) {
                    throw CompatErrors.storage(path, ex.status(), "Failed to read Splunk journal [" + path + "]: " + ex.getMessage());
                }
                skip = 0;
            }
            return true;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            int n = read(one, 0, 1);
            return n < 0 ? -1 : one[0] & 0xFF;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (len == 0) {
                return 0;
            }
            while (advance()) {
                int n = current.read(b, off, len);
                if (n >= 0) {
                    return n;
                }
                current.close();
                current = null;
            }
            return -1;
        }

        @Override
        public void close() throws IOException {
            if (current != null) {
                current.close();
                current = null;
            }
        }
    }

    /** At most {@code limit} bytes of a stream: the length the file source planned with. */
    private static final class BoundedInputStream extends InputStream {
        private final InputStream in;
        private long left;

        BoundedInputStream(InputStream in, long limit) {
            this.in = in;
            this.left = limit;
        }

        @Override
        public int read() throws IOException {
            if (left <= 0) {
                return -1;
            }
            int c = in.read();
            if (c >= 0) {
                left--;
            }
            return c;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (left <= 0) {
                return -1;
            }
            int n = in.read(b, off, (int) Math.min(len, left));
            if (n > 0) {
                left -= n;
            }
            return n;
        }

        @Override
        public void close() throws IOException {
            in.close();
        }
    }

    /**
     * A resource that names a directory rather than a pattern: the file source reads such a resource as one object.
     * A dataset created by 0.2.x looks like this; it has to be re-created with {@code /**} on its resource.
     */
    private record NotABucketTree(StoragePath path) implements CompatStorageObject {

        private RuntimeException error() {
            return CompatErrors.misconfigured(
                path,
                "Splunk dataset resource ["
                    + path
                    + "] must be a pattern over the bucket tree, e.g. ["
                    + (path.toString().endsWith("/") ? path : path + "/")
                    + "**]; re-create the dataset with that resource"
            );
        }

        @Override
        public InputStream newStream(long position, long length) {
            throw error();
        }

        @Override
        public long length() {
            throw error();
        }

        @Override
        public Instant lastModified() {
            throw error();
        }

        @Override
        public boolean exists() {
            throw error();
        }
    }
}
