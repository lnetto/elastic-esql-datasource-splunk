/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.expression.predicate.Range;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Bucket pruning from the query's WHERE clause: the filter the format reader is handed
 * ({@link SplunkFormatReader#filterPushdownSupport}). The filters stay in the plan and are evaluated on every row
 * afterwards, so this only has to be conservative: understand {@code splunk.time} and {@code @timestamp} bounds and
 * {@code splunk.index ==}/{@code IN}, ignore the rest. Inclusive/exclusive bounds are both treated as inclusive
 * (never prunes a bucket it shouldn't).
 *
 * <p>{@code @timestamp} bounds are kept apart: they only prune while {@code @timestamp} is the event time (the
 * default {@code timestamp_field}), which the reader knows and the planner doesn't.
 */
final class FilterHints {

    /** Bounds on {@code splunk.time}, always the event time. */
    long earliestMs = Long.MIN_VALUE;
    long latestMs = Long.MAX_VALUE;
    /** Bounds on {@code @timestamp}. */
    long timestampEarliestMs = Long.MIN_VALUE;
    long timestampLatestMs = Long.MAX_VALUE;
    /** Allowed index names, or null for "any". */
    Set<String> indexes;

    static FilterHints from(List<Expression> filters) {
        FilterHints h = new FilterHints();
        if (filters != null) {
            for (Expression f : filters) {
                h.visit(f);
            }
        }
        return h;
    }

    private void visit(Expression e) {
        if (e instanceof And and) {
            visit(and.left());
            visit(and.right());
        } else if (e instanceof Range r && isTime(r.value())) {
            lowerTime(r.value(), r.lower());
            upperTime(r.value(), r.upper());
        } else if (e instanceof In in && isField(in.value(), SplunkSchema.INDEX)) {
            Set<String> names = new HashSet<>();
            for (Expression v : in.list()) {
                String s = keyword(v);
                if (s == null) {
                    return;                        // non-literal member: can't prune on it
                }
                names.add(s);
            }
            restrictIndexes(names);
        } else if (e instanceof EsqlBinaryComparison c) {
            boolean fieldLeft = isTime(c.left()) || isField(c.left(), SplunkSchema.INDEX);
            Expression field = fieldLeft ? c.left() : c.right();
            Expression value = fieldLeft ? c.right() : c.left();
            // normalise "literal OP field" to "field OP' literal"
            boolean greater = c instanceof GreaterThan || c instanceof GreaterThanOrEqual;
            boolean less = c instanceof LessThan || c instanceof LessThanOrEqual;
            if (fieldLeft == false) {
                boolean swap = greater;
                greater = less;
                less = swap;
            }
            if (isTime(field)) {
                if (greater || c instanceof Equals) {
                    lowerTime(field, value);
                }
                if (less || c instanceof Equals) {
                    upperTime(field, value);
                }
            } else if (isField(field, SplunkSchema.INDEX) && c instanceof Equals) {
                String s = keyword(value);
                if (s != null) {
                    restrictIndexes(Set.of(s));
                }
            }
        }
    }

    private void lowerTime(Expression field, Expression v) {
        Long ms = millis(v);
        if (ms == null) {
            return;
        }
        if (isField(field, SplunkSchema.TIME)) {
            earliestMs = Math.max(earliestMs, ms);
        } else {
            timestampEarliestMs = Math.max(timestampEarliestMs, ms);
        }
    }

    private void upperTime(Expression field, Expression v) {
        Long ms = millis(v);
        if (ms == null) {
            return;
        }
        if (isField(field, SplunkSchema.TIME)) {
            latestMs = Math.min(latestMs, ms);
        } else {
            timestampLatestMs = Math.min(timestampLatestMs, ms);
        }
    }

    private void restrictIndexes(Set<String> names) {
        if (indexes == null) {
            indexes = new HashSet<>(names);
        } else {
            indexes.retainAll(names);
        }
    }

    /** Whether a bucket of this index may hold a matching event. */
    boolean keepsIndex(String index) {
        return indexes == null || indexes.contains(index);
    }

    /**
     * Whether a bucket whose events lie in {@code [oldest, newest]} (epoch seconds, {@link BucketDiscovery#UNKNOWN}
     * when not known) may hold a matching event.
     *
     * @param timestampIsEventTime whether {@code @timestamp} is the event time, so its bounds apply too
     */
    boolean keepsTimeRange(long newest, long oldest, boolean timestampIsEventTime) {
        long earliest = earliestMs;
        long latest = latestMs;
        if (timestampIsEventTime) {
            earliest = Math.max(earliest, timestampEarliestMs);
            latest = Math.min(latest, timestampLatestMs);
        }
        // bucket ranges are whole seconds: [oldest, newest + 1s)
        if (newest != BucketDiscovery.UNKNOWN && earliest != Long.MIN_VALUE && (newest + 1) * 1000L <= earliest) {
            return false;
        }
        return oldest == BucketDiscovery.UNKNOWN || latest == Long.MAX_VALUE || oldest * 1000L <= latest;
    }

    /** Whether there's a time bound at all (worth looking up a bucket's range for). */
    boolean boundsTime(boolean timestampIsEventTime) {
        return earliestMs != Long.MIN_VALUE
            || latestMs != Long.MAX_VALUE
            || (timestampIsEventTime && (timestampEarliestMs != Long.MIN_VALUE || timestampLatestMs != Long.MAX_VALUE));
    }

    boolean prunes() {
        return indexes != null || boundsTime(true);
    }

    /** Bucket ranges are event-time ranges: {@code splunk.time}, and {@code @timestamp} (while it is the event time). */
    private static boolean isTime(Expression e) {
        return isField(e, SplunkSchema.TIME) || isField(e, SplunkSchema.TIMESTAMP);
    }

    private static boolean isField(Expression e, String name) {
        return e instanceof Attribute a && a.name().equals(name);
    }

    private static Long millis(Expression e) {
        return e instanceof Literal l && l.value() instanceof Long v ? v : null;
    }

    private static String keyword(Expression e) {
        if (e instanceof Literal l) {
            if (l.value() instanceof BytesRef b) {
                return b.utf8ToString();
            }
            if (l.value() instanceof String s) {
                return s;
            }
        }
        return null;
    }

    @Override
    public String toString() {
        return "FilterHints[splunk.time="
            + earliestMs
            + ".."
            + latestMs
            + ", @timestamp="
            + timestampEarliestMs
            + ".."
            + timestampLatestMs
            + ", indexes="
            + indexes
            + "]";
    }
}
