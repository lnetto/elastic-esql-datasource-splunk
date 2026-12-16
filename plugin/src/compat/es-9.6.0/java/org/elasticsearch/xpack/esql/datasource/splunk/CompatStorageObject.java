/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

/**
 * {@link StorageObject} with the parts of the SPI that differ between Elasticsearch releases
 * (Elasticsearch 9.6.0 and later). Build.gradle picks the compat source set by esVersion.
 */
interface CompatStorageObject extends StorageObject {

    @Override
    default StorageIdentity storageIdentity() {
        // Nothing to share between reads: a journal is read once per query, start to end.
        return StorageIdentity.unique();
    }

    @Override
    default void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
        // Journals are read through the plugin's own S3/filesystem client, which publishes no I/O counters.
    }
}
