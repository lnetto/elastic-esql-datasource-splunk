/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * Decodes one bucket's journal into ES|QL {@link Page}s. Only the requested columns are materialised; indexed
 * fields are only decoded when one is projected. Stops at the row limit.
 *
 * <p>Every column comes out in the type the query was planned with: a column this plugin doesn't produce, or one
 * planned with another type than it has, is all null.
 */
final class JournalCursor implements CloseableIterator<Page> {

    static final int DEFAULT_BATCH = 1000;
    /** Flush a page early once this much _raw has accumulated, so huge events don't blow the breaker. */
    static final long MAX_PAGE_RAW_BYTES = 8L * 1024 * 1024;

    private enum Kind {
        TIME,
        FIELD_TIME,
        INDEXTIME,
        INDEX,
        HOST,
        SOURCE,
        LOG_PATH,
        SOURCETYPE,
        RAW,
        BUCKET,
        FIELD,
        /** Not produced here (or planned with another type): nulls of the planned type. */
        NULL
    }

    private final BlockFactory blockFactory;
    private final int batchSize;
    private final long rowLimit;
    private final long earliestMs;
    private final long latestMs;
    private final Kind[] kinds;
    private final DataType[] types;
    private final byte[][] fieldKeys;
    private final boolean decodeFields;

    private final JournalDecoder.Event event = new JournalDecoder.Event();
    private final JournalOpener opener;
    private final StoragePath path;
    private JournalDecoder decoder;
    private final BytesRef currentIndex;
    private final BytesRef currentBucket;
    private long emitted;
    private Page pending;
    private boolean exhausted;

    /** Opens the bucket's decoder on first use, so a query that reads no row (LIMIT 0) never fetches the journal. */
    @FunctionalInterface
    interface JournalOpener {
        JournalDecoder open(boolean decodeFields) throws IOException;
    }

    /**
     * @param path the journal, for error messages
     */
    JournalCursor(
        JournalOpener opener,
        StoragePath path,
        String index,
        String bucketId,
        List<Attribute> attributes,
        BlockFactory blockFactory,
        int batchSize,
        long rowLimit,
        long earliestSeconds,
        long latestSeconds,
        String timestampField
    ) {
        this.opener = opener;
        this.path = path;
        this.currentIndex = new BytesRef(index);
        this.currentBucket = new BytesRef(bucketId);
        this.blockFactory = blockFactory;
        this.batchSize = batchSize > 0 ? batchSize : DEFAULT_BATCH;
        this.rowLimit = rowLimit < 0 ? Long.MAX_VALUE : rowLimit;
        this.earliestMs = earliestSeconds == BucketDiscovery.UNKNOWN ? Long.MIN_VALUE : earliestSeconds * 1000L;
        this.latestMs = latestSeconds == BucketDiscovery.UNKNOWN ? Long.MAX_VALUE : latestSeconds * 1000L + 999L;
        this.kinds = new Kind[attributes.size()];
        this.types = new DataType[attributes.size()];
        this.fieldKeys = new byte[attributes.size()][];
        boolean anyField = false;
        for (int i = 0; i < attributes.size(); i++) {
            String name = attributes.get(i).name();
            types[i] = attributes.get(i).dataType();
            kinds[i] = switch (name) {
                case SplunkSchema.TIMESTAMP -> timestampKind(timestampField);
                case SplunkSchema.MESSAGE -> Kind.RAW;
                case SplunkSchema.HOST_NAME, SplunkSchema.HOST -> Kind.HOST;
                case SplunkSchema.LOG_FILE_PATH -> Kind.LOG_PATH;
                case SplunkSchema.INDEX -> Kind.INDEX;
                case SplunkSchema.SOURCE -> Kind.SOURCE;
                case SplunkSchema.SOURCETYPE -> Kind.SOURCETYPE;
                case SplunkSchema.TIME -> Kind.TIME;
                case SplunkSchema.INDEX_TIME -> Kind.INDEXTIME;
                case SplunkSchema.BUCKET -> Kind.BUCKET;
                default -> name.startsWith(SplunkSchema.FIELDS_PREFIX) ? Kind.FIELD : Kind.NULL;
            };
            if (kinds[i] != Kind.NULL && naturalType(kinds[i]) != types[i]) {
                kinds[i] = Kind.NULL;               // never a block of another type than planned
            }
            if (kinds[i] == Kind.FIELD) {
                String key = name.startsWith(SplunkSchema.FIELDS_PREFIX) ? name.substring(SplunkSchema.FIELDS_PREFIX.length()) : name;
                fieldKeys[i] = key.getBytes(StandardCharsets.UTF_8);
                anyField = true;
            } else if (kinds[i] == Kind.FIELD_TIME) {
                fieldKeys[i] = timestampField.getBytes(StandardCharsets.UTF_8);
                anyField = true;
            }
        }
        this.decodeFields = anyField;
    }

    private static DataType naturalType(Kind kind) {
        return switch (kind) {
            case TIME, INDEXTIME, FIELD_TIME -> DataType.DATETIME;
            default -> DataType.KEYWORD;
        };
    }

    @Override
    public boolean hasNext() {
        if (pending == null && exhausted == false) {
            pending = fill();
            if (pending == null) {
                exhausted = true;
                closeDecoder();
            }
        }
        return pending != null;
    }

    @Override
    public Page next() {
        if (hasNext() == false) {
            throw new NoSuchElementException();
        }
        Page p = pending;
        pending = null;
        return p;
    }

    /** Builds the next page, or returns null when there are no more rows. */
    private Page fill() {
        if (emitted >= rowLimit) {
            return null;
        }
        Block.Builder[] builders = new Block.Builder[kinds.length];
        boolean success = false;
        try {
            for (int i = 0; i < kinds.length; i++) {
                builders[i] = kinds[i] == Kind.NULL
                    ? PlannerUtils.toElementType(types[i]).newBlockBuilder(batchSize, blockFactory)
                    : switch (kinds[i]) {
                        case TIME, INDEXTIME, FIELD_TIME -> blockFactory.newLongBlockBuilder(batchSize);
                        default -> blockFactory.newBytesRefBlockBuilder(batchSize);
                    };
            }
            int rows = 0;
            long rawBytes = 0;
            BytesRef scratch = new BytesRef();
            while (rows < batchSize && emitted < rowLimit && rawBytes < MAX_PAGE_RAW_BYTES && nextEvent()) {
                JournalDecoder.Event e = event;
                for (int i = 0; i < kinds.length; i++) {
                    switch (kinds[i]) {
                        case TIME -> ((LongBlock.Builder) builders[i]).appendLong(e.timeMillis);
                        case INDEXTIME -> ((LongBlock.Builder) builders[i]).appendLong(e.indexTimeSeconds * 1000L);
                        case FIELD_TIME -> appendFieldTime((LongBlock.Builder) builders[i], fieldKeys[i], e.fields);
                        case INDEX -> ((BytesRefBlock.Builder) builders[i]).appendBytesRef(currentIndex);
                        case HOST -> ((BytesRefBlock.Builder) builders[i]).appendBytesRef(ref(scratch, e.host, e.host.length));
                        case SOURCE -> ((BytesRefBlock.Builder) builders[i]).appendBytesRef(ref(scratch, e.source, e.source.length));
                        case LOG_PATH -> {
                            if (SplunkSchema.isFilePath(e.source)) {
                                ((BytesRefBlock.Builder) builders[i]).appendBytesRef(ref(scratch, e.source, e.source.length));
                            } else {
                                builders[i].appendNull();
                            }
                        }
                        case SOURCETYPE -> ((BytesRefBlock.Builder) builders[i]).appendBytesRef(
                            ref(scratch, e.sourcetype, e.sourcetype.length)
                        );
                        case RAW -> ((BytesRefBlock.Builder) builders[i]).appendBytesRef(ref(scratch, e.raw, e.rawLength));
                        case BUCKET -> ((BytesRefBlock.Builder) builders[i]).appendBytesRef(currentBucket);
                        case FIELD -> appendField((BytesRefBlock.Builder) builders[i], fieldKeys[i], e.fields, scratch);
                        case NULL -> builders[i].appendNull();
                    }
                }
                rows++;
                emitted++;
                rawBytes += e.rawLength;
            }
            if (rows == 0) {
                return null;
            }
            Block[] blocks = new Block[builders.length];
            try {
                for (int i = 0; i < builders.length; i++) {
                    blocks[i] = builders[i].build();
                }
            } catch (RuntimeException ex) {
                Releasables.closeExpectNoException(blocks);
                throw ex;
            }
            success = true;
            return new Page(rows, blocks);
        } finally {
            Releasables.closeExpectNoException(builders);
            if (success == false) {
                closeDecoder();
            }
        }
    }

    private static BytesRef ref(BytesRef scratch, byte[] bytes, int length) {
        scratch.bytes = bytes;
        scratch.offset = 0;
        scratch.length = length;
        return scratch;
    }

    /** {@code @timestamp} from {@code timestamp_field}: _time (default), _indextime, or an indexed field. */
    private static Kind timestampKind(String timestampField) {
        if (timestampField == null || timestampField.equals(SplunkConfig.TIME)) {
            return Kind.TIME;
        }
        return timestampField.equals(SplunkConfig.INDEX_TIME) ? Kind.INDEXTIME : Kind.FIELD_TIME;
    }

    /** First value of the field that parses as a timestamp; null when absent or unparseable. */
    private static void appendFieldTime(LongBlock.Builder b, byte[] key, List<byte[]> fields) {
        for (int i = 0; i < fields.size(); i += 2) {
            if (Arrays.equals(fields.get(i), key)) {
                Long ms = TimestampParser.parseMillis(fields.get(i + 1));
                if (ms != null) {
                    b.appendLong(ms);
                    return;
                }
            }
        }
        b.appendNull();
    }

    private static void appendField(BytesRefBlock.Builder b, byte[] key, List<byte[]> fields, BytesRef scratch) {
        int matches = 0;
        for (int i = 0; i < fields.size(); i += 2) {
            if (Arrays.equals(fields.get(i), key)) {
                matches++;
            }
        }
        if (matches == 0) {
            b.appendNull();
            return;
        }
        if (matches > 1) {
            b.beginPositionEntry();
        }
        for (int i = 0; i < fields.size(); i += 2) {
            if (Arrays.equals(fields.get(i), key)) {
                byte[] v = fields.get(i + 1);
                b.appendBytesRef(ref(scratch, v, v.length));
            }
        }
        if (matches > 1) {
            b.endPositionEntry();
        }
    }

    /** Advances to the next in-window event. */
    private boolean nextEvent() {
        try {
            if (decoder == null) {
                if (exhausted) {
                    return false;
                }
                decoder = opener.open(decodeFields);
            }
            while (decoder.next(event)) {
                if (event.timeMillis >= earliestMs && event.timeMillis <= latestMs) {
                    return true;
                }
            }
        } catch (IOException e) {
            if (e instanceof BucketStore.StoreException se) {
                throw CompatErrors.storage(path, se.status(), "Failed to read Splunk journal [" + path + "]: " + e.getMessage());
            }
            throw malformed(e);
        } catch (ElasticsearchException e) {
            throw e;                            // already an error for the user (the store failed mid-read)
        } catch (RuntimeException e) {
            // corrupt bytes can also fail unchecked, in a decompressor (aircompressor's MalformedInputException) or an index
            throw malformed(e);
        }
        return false;
    }

    private RuntimeException malformed(Exception e) {
        long at = decoder == null ? 0 : decoder.position();
        String detail = e instanceof IOException ? e.getMessage() : e.toString();
        return CompatErrors.malformed(path, "Splunk journal [" + path + "] does not decode at offset " + at + ": " + detail);
    }

    private void closeDecoder() {
        if (decoder != null) {
            try {
                decoder.close();
            } catch (IOException e) {
                // best effort
            }
            decoder = null;
        }
    }

    @Override
    public void close() {
        closeDecoder();
        if (pending != null) {
            pending.releaseBlocks();
            pending = null;
        }
    }
}
