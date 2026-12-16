/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

/**
 * {@link StorageProvider} with the parts of the SPI that differ between Elasticsearch releases
 * (Elasticsearch 9.6.0 and later). Build.gradle picks the compat source set by esVersion.
 */
interface CompatStorageProvider extends StorageProvider {

    @Override
    default StorageChildren listChildren(StoragePath prefix, int limit) {
        // Nothing to list: reads go through the connector, not a directory tree (as for Arrow Flight).
        return null;
    }
}
