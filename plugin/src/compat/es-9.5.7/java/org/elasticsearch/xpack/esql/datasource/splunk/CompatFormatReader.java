/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;

/**
 * {@link FormatReader} with the parts of the SPI that differ between Elasticsearch releases. Build.gradle picks the
 * compat source set by esVersion.
 */
interface CompatFormatReader extends FormatReader {}
