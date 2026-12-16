/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.common.logging.LogConfigurator;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FilterHintsTests {

    static {
        // Elasticsearch classes log; outside a node, logging needs setting up first
        LogConfigurator.configureESLogging();
    }

    private static Attribute attr(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type, Nullability.TRUE, null, false);
    }

    private static final Attribute TS = attr(SplunkSchema.TIMESTAMP, DataType.DATETIME);
    private static final Attribute TIME = attr(SplunkSchema.TIME, DataType.DATETIME);
    private static final Attribute INDEX = attr(SplunkSchema.INDEX, DataType.KEYWORD);
    private static final Attribute MSG = attr(SplunkSchema.MESSAGE, DataType.KEYWORD);

    private static Literal ms(long v) {
        return new Literal(Source.EMPTY, v, DataType.DATETIME);
    }

    private static Literal kw(String s) {
        return new Literal(Source.EMPTY, new BytesRef(s), DataType.KEYWORD);
    }

    @Test
    void timestampBoundsPruneOnlyWhileItIsEventTime() {
        // @timestamp >= 2024-03-01: a January bucket can't match
        FilterHints h = FilterHints.from(List.of(new GreaterThanOrEqual(Source.EMPTY, TS, ms(1709251200000L), null)));
        assertTrue(h.prunes());
        assertFalse(h.keepsTimeRange(1706745599, 1704067200, true));
        assertTrue(h.keepsTimeRange(1709337599, 1709251200, true));
        assertTrue(h.keepsTimeRange(1706745599, 1704067200, false), "@timestamp is not the event time");
        assertTrue(h.keepsTimeRange(BucketDiscovery.UNKNOWN, BucketDiscovery.UNKNOWN, true));
    }

    @Test
    void eventTimeAndIndex() {
        FilterHints h = FilterHints.from(
            List.of(new LessThan(Source.EMPTY, TIME, ms(1704067200000L), null), new Equals(Source.EMPTY, INDEX, kw("fw"), null))
        );
        assertFalse(h.keepsTimeRange(1709337599, 1709251200, false));
        assertTrue(h.keepsTimeRange(1704067199, 1700000000, false));
        assertTrue(h.keepsIndex("fw"));
        assertFalse(h.keepsIndex("main"));
    }

    @Test
    void pushdownKeepsEveryFilterInThePlan() {
        Expression time = new GreaterThanOrEqual(Source.EMPTY, TS, ms(1709251200000L), null);
        Expression other = new Equals(Source.EMPTY, MSG, kw("x"), null);
        FilterPushdownSupport.PushdownResult r = SplunkFormatReader.pushFilters(List.of(time, other));
        assertTrue(r.hasPushedFilter());
        assertEquals(List.of(time), r.pushedExpressions());
        assertEquals(List.of(time, other), r.remainder());
        FilterPushdownSupport.PushdownResult none = SplunkFormatReader.pushFilters(List.of(other));
        assertFalse(none.hasPushedFilter());
        assertSame(other, none.remainder().get(0));
    }
}
