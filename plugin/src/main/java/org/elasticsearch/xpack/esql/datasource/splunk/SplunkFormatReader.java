/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

/**
 * Reads one Splunk bucket, a "file" of {@link SplunkStorageProvider}, as rows: decompresses its journal (gzip, zstd
 * or lz4, recognised from the bytes) and decodes the events ({@link JournalDecoder}). Elasticsearch 9.5.6 and later
 * read a registered dataset only through their file source (a storage provider plus a format reader), so this is how
 * datasets are served on every version; the validator stores {@code format: splunk} on every dataset so the file
 * source picks this reader.
 *
 * <p>The schema is the same for every bucket of a dataset: the fixed columns plus {@code splunk.fields.*} for the
 * indexed fields found by sampling buckets across the whole dataset ({@link FieldDiscovery}, cached for
 * {@link #FIELD_CACHE_MILLIS} per dataset definition and store). Rows come out in the columns and types the query was planned with.
 *
 * <p>Pruning: the dataset's {@code earliest}/{@code latest} drop buckets when they are listed; a WHERE clause on
 * {@code splunk.time}/{@code @timestamp} or {@code splunk.index} skips a bucket whose name (or SmartStore receipt)
 * shows it can't match, without fetching its journal ({@link #filterPushdownSupport}). The filters stay in the
 * plan, so they still apply to every row.
 */
final class SplunkFormatReader implements CompatFormatReader {

    private static final Logger logger = LogManager.getLogger(SplunkFormatReader.class);

    static final String FORMAT = "splunk";
    /** The extension of the files {@link SplunkStorageProvider} lists, one per bucket. */
    static final String EXTENSION = ".splunk";

    private final BlockFactory blockFactory;
    private final Map<String, Object> config;
    /** The columns the query was planned with, when the file source passes them on ({@link #withSchema}). */
    private final List<Attribute> schema;
    /** The WHERE clause's prunable parts ({@link #withPushedFilter}), or null. */
    private final FilterHints hints;

    SplunkFormatReader(BlockFactory blockFactory, Map<String, Object> config, List<Attribute> schema, FilterHints hints) {
        this.blockFactory = blockFactory;
        this.config = config == null ? Map.of() : config;
        this.schema = schema;
        this.hints = hints;
    }

    private SplunkConfig parseConfig(StoragePath path) {
        try {
            // the root the validator stored; without one (not created through the validator), the journal's own
            // directory stands in: index names still come from the path, and no other bucket is sampled
            String root = SplunkConfig.effective(config).get(SplunkConfig.ROOT_KEY) != null ? null : parent(path.toString());
            return SplunkConfig.parse(root, config);
        } catch (IllegalArgumentException e) {
            throw CompatErrors.misconfigured(path, e.getMessage());
        }
    }

    @Override
    public SourceMetadata metadata(StorageObject object) throws IOException {
        SplunkConfig cfg = parseConfig(object.path());
        Set<String> fields = new LinkedHashSet<>(cfg.fields());
        if (cfg.autoFields() && SplunkConfig.effective(config).get(SplunkConfig.ROOT_KEY) != null) {
            fields.addAll(discoveredFields(cfg, object.path()));
        }
        return new SimpleSourceMetadata(
            SplunkSchema.attributes(List.copyOf(fields), cfg.timestampField()),
            FORMAT,
            object.path().toString()
        );
    }

    static final long FIELD_CACHE_MILLIS = TimeUnit.MINUTES.toMillis(10);
    /** Dataset definitions whose field names are kept; each holds at most what {@link FieldDiscovery} lets a sample hold. */
    static final int FIELD_CACHE_MAX = 64;

    /**
     * Discovered field names per dataset definition and store, node-wide: every query plans, sampling shouldn't happen
     * every time. A sampling that is under way or done, least recently used first, and the first out when there are
     * more than {@link #FIELD_CACHE_MAX}. Guarded by itself, and never held while a store is read: a store that is
     * slow to answer keeps only the queries of its own dataset waiting, on the one sampling they share.
     */
    private static final Map<List<Object>, CompletableFuture<CachedFields>> FIELD_CACHE = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<List<Object>, CompletableFuture<CachedFields>> eldest) {
            return size() > FIELD_CACHE_MAX;
        }
    };

    /** Names kept as a sorted list: a copied Set would lose the order and reshuffle the schema. */
    private record CachedFields(List<String> names, long expiresAt) {}

    static int fieldCacheSize() {
        synchronized (FIELD_CACHE) {
            return FIELD_CACHE.size();
        }
    }

    /**
     * Everything that changes which buckets are sampled, and which store they are read from: the same
     * {@code splunks3://bucket/prefix} at another endpoint, or seen with other credentials, is another dataset's data.
     * A list, not a joined string, so no setting's value can be taken for another's. The secret key itself is not kept.
     */
    static List<Object> fieldCacheKey(SplunkConfig cfg, Map<String, Object> effective) {
        return Arrays.asList(
            cfg.location(),
            Objects.toString(effective.get("index"), null),
            Objects.toString(effective.get("index_pattern"), null),
            Objects.toString(effective.get("earliest"), null),
            Objects.toString(effective.get("latest"), null),
            cfg.s3Endpoint(),
            cfg.s3Region(),
            cfg.s3PathStyle(),
            credentialsDigest(cfg.accessKey(), cfg.secretKey())
        );
    }

    private static String credentialsDigest(String... credentials) {
        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            for (String c : credentials) {
                sha256.update((c == null ? "" : c).getBytes(StandardCharsets.UTF_8));
                sha256.update((byte) (c == null ? 0 : 1));
            }
            return HexFormat.of().formatHex(sha256.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);                 // every JVM has SHA-256
        }
    }

    private static boolean stale(CompletableFuture<CachedFields> sampling, long now) {
        return sampling.isDone() && (sampling.isCompletedExceptionally() || sampling.join().expiresAt() <= now);
    }

    private List<String> discoveredFields(SplunkConfig cfg, StoragePath path) {
        List<Object> key = fieldCacheKey(cfg, SplunkConfig.effective(config));
        long now = System.currentTimeMillis();
        CompletableFuture<CachedFields> sampling;
        CompletableFuture<CachedFields> mine = null;
        synchronized (FIELD_CACHE) {
            sampling = FIELD_CACHE.get(key);
            if (sampling == null || stale(sampling, now)) {
                FIELD_CACHE.values().removeIf(other -> stale(other, now));
                sampling = mine = new CompletableFuture<>();
                FIELD_CACHE.put(key, mine);
            }
        }
        if (mine == null) {
            try {
                return sampling.join().names();
            } catch (CompletionException e) {
                throw e.getCause() instanceof RuntimeException failure ? failure : e;
            }
        }
        try {
            List<String> names = sample(cfg, path);
            mine.complete(new CachedFields(names, now + FIELD_CACHE_MILLIS));
            return names;
        } catch (RuntimeException | Error e) {
            synchronized (FIELD_CACHE) {
                FIELD_CACHE.remove(key, mine);                  // a failure is not cached: the next query tries again
            }
            mine.completeExceptionally(e);
            throw e;
        }
    }

    private static List<String> sample(SplunkConfig cfg, StoragePath path) {
        try (BucketStore store = cfg.openStore()) {
            List<BucketDiscovery.BucketRef> buckets = BucketDiscovery.discover(store, cfg).buckets();
            return List.copyOf(FieldDiscovery.sample(store, buckets));    // TreeSet order
        } catch (BucketStore.StoreException e) {
            throw CompatErrors.storage(path, e.status(), "Failed to sample Splunk buckets at [" + cfg.location() + "]: " + e.getMessage());
        } catch (IOException e) {
            throw CompatErrors.storage(path, 0, "Failed to sample Splunk buckets at [" + cfg.location() + "]: " + e);
        }
    }

    @Override
    public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
        List<Attribute> planned = context.readSchema() != null && context.readSchema().isEmpty() == false ? context.readSchema() : schema;
        SplunkConfig cfg = parseConfig(object.path());
        if (object instanceof SplunkStorageProvider.JournalObject j && j.isPlaceholder()) {
            return empty();
        }
        Bucket bucket = bucket(cfg, object.path());
        if (skips(bucket, cfg)) {
            return empty();
        }
        List<Attribute> attributes = columns(planned, context.projectedColumns(), cfg);
        int limit = context.rowLimit();
        return new JournalCursor(decodeFields -> {
            InputStream raw = object.newStream();
            try {
                return new JournalDecoder(JournalStreams.decompress(new BufferedInputStream(raw, 256 * 1024)), decodeFields);
            } catch (IOException | RuntimeException e) {
                raw.close();
                throw e;
            }
        },
            object.path(),
            bucket.index(),
            bucket.id(),
            attributes,
            blockFactory,
            context.batchSize(),
            limit == FormatReader.NO_LIMIT || limit < 0 ? -1 : limit,
            cfg.earliest(),
            cfg.latest(),
            cfg.timestampField()
        );
    }

    /** Where a journal sits: its bucket's index and id, and the bucket's directory (as a location). */
    record Bucket(String index, String id, String dirLocation) {}

    /**
     * The bucket a journal path belongs to. The index is the {@code index} setting, else {@code index_pattern} or the
     * layout rules applied to the bucket's path below the dataset's root ({@link BucketDiscovery#indexFor}).
     */
    static Bucket bucket(SplunkConfig cfg, StoragePath path) {
        String journalDir = parent(path.toString());
        String bucketDirLocation = BucketDiscovery.bucketDirOf(journalDir);
        String root = cfg.location();
        String rel;
        if (bucketDirLocation.startsWith(root + "/")) {
            rel = bucketDirLocation.substring(root.length() + 1);
        } else if (bucketDirLocation.equals(root)) {
            rel = "";
        } else {
            // not below the stored root (the resource changed?): the path without its scheme
            int s = bucketDirLocation.indexOf("://");
            rel = s < 0 ? bucketDirLocation : bucketDirLocation.substring(s + 3);
            while (rel.startsWith("/")) {
                rel = rel.substring(1);
            }
        }
        String id = rel.isEmpty() ? cfg.rootName() : BucketDiscovery.lastSegment(rel);
        String index = cfg.index() != null ? cfg.index() : BucketDiscovery.indexFor(rel, cfg.rootName(), cfg.indexPattern());
        return new Bucket(index, id, bucketDirLocation);
    }

    /** Whether the pushed WHERE clause rules the whole bucket out. */
    private boolean skips(Bucket bucket, SplunkConfig cfg) {
        if (hints == null) {
            return false;
        }
        if (hints.keepsIndex(bucket.index()) == false) {
            return true;
        }
        boolean timestampIsEventTime = cfg.timestampField().equals(SplunkConfig.TIME);
        if (hints.boundsTime(timestampIsEventTime) == false) {
            return false;
        }
        long[] range = BucketDiscovery.nameRange(bucket.id());
        if (range == null) {
            range = receiptRange(bucket);
        }
        if (range == null) {
            return false;
        }
        boolean keep = hints.keepsTimeRange(range[0], range[1], timestampIsEventTime);
        if (keep == false) {
            logger.debug("[{}] skipped by {}: events in [{}, {}]", bucket.dirLocation(), hints, range[1], range[0]);
        }
        return keep == false;
    }

    /** A SmartStore bucket's {@code [newest, oldest]} from its {@code receipt.json}; null when there's none. */
    private long[] receiptRange(Bucket bucket) {
        try (BucketStore store = SplunkConfig.parse(bucket.dirLocation(), config).openStore()) {
            return BucketDiscovery.receiptRange(BucketDiscovery.readReceipt(store, "receipt.json"));
        } catch (IOException | RuntimeException e) {
            return null;                        // no pruning, the rows are still filtered
        }
    }

    /**
     * The columns to emit, in the planned types. Only a column the plan doesn't know (no plan at all) takes its type
     * from this plugin's schema; one the plugin doesn't produce is emitted all null.
     */
    static List<Attribute> columns(List<Attribute> planned, List<String> projected, SplunkConfig cfg) {
        List<Attribute> own = SplunkSchema.attributes(cfg.fields(), cfg.timestampField());
        Map<String, Attribute> byName = new HashMap<>();
        own.forEach(a -> byName.put(a.name(), a));
        if (planned != null) {
            planned.forEach(a -> byName.put(a.name(), a));
        }
        List<String> names = projected != null ? projected
            : planned != null ? planned.stream().map(Attribute::name).toList()
            : own.stream().map(Attribute::name).toList();
        List<Attribute> attributes = new ArrayList<>(names.size());
        for (String name : names) {
            Attribute a = byName.get(name);
            attributes.add(a != null ? a : SplunkSchema.keyword(name));
        }
        return attributes;
    }

    private static String parent(String path) {
        int slash = path.lastIndexOf('/');
        return slash < 0 ? path : path.substring(0, slash);
    }

    private static CloseableIterator<Page> empty() {
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public Page next() {
                throw new NoSuchElementException();
            }

            @Override
            public void close() {}
        };
    }

    @Override
    public FormatReader withSchema(List<Attribute> plannedSchema) {
        return new SplunkFormatReader(blockFactory, config, plannedSchema, hints);
    }

    @Override
    public FormatReader withPushedFilter(Object pushedFilter) {
        return new SplunkFormatReader(blockFactory, config, schema, pushedFilter instanceof FilterHints h ? h : null);
    }

    @Override
    public FilterPushdownSupport filterPushdownSupport() {
        return SplunkFormatReader::pushFilters;
    }

    /**
     * Takes the time and index conditions to skip whole buckets with, and leaves every condition in the plan
     * (pruning is per bucket; rows are still filtered by Elasticsearch).
     */
    static FilterPushdownSupport.PushdownResult pushFilters(List<Expression> filters) {
        List<Expression> used = new ArrayList<>();
        for (Expression f : filters) {
            if (FilterHints.from(List.of(f)).prunes()) {
                used.add(f);
            }
        }
        if (used.isEmpty()) {
            return FilterPushdownSupport.PushdownResult.none(filters);
        }
        return new FilterPushdownSupport.PushdownResult(FilterHints.from(used), used, filters);
    }

    @Override
    public String formatName() {
        return FORMAT;
    }

    @Override
    public List<String> fileExtensions() {
        return List.of(EXTENSION);
    }

    @Override
    public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> newConfig) {
        return Configured.fromKnownSubset(
            new SplunkFormatReader(blockFactory, newConfig, schema, hints),
            newConfig,
            SplunkConfig.READER_KEYS
        );
    }

    @Override
    public RowPositionStrategy rowPositionStrategy() {
        return PassThroughRowPositionStrategy.INSTANCE;
    }

    @Override
    public void close() {}
}
