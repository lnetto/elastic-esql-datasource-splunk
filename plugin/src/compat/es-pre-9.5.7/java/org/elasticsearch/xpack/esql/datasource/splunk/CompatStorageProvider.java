/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

/**
 * {@link StorageProvider} with the parts of the SPI that differ between Elasticsearch releases
 * (before 9.5.7). Build.gradle picks the compat source set by esVersion.
 */
interface CompatStorageProvider extends StorageProvider {}
