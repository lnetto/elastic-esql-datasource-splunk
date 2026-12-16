/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;

import java.util.List;

/**
 * Builds a {@link SplitDiscoveryResult}, whose constructors differ between Elasticsearch releases
 * (Elasticsearch 9.6.0 and later). Build.gradle picks the compat source set by esVersion.
 */
final class CompatSplitDiscovery {

    private CompatSplitDiscovery() {}

    static SplitDiscoveryResult result(List<ExternalSplit> splits, int filesScanned) {
        return new SplitDiscoveryResult(splits, filesScanned, false, 0L);
    }
}
