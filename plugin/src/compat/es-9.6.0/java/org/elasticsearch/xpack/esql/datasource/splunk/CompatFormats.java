/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;

import java.util.Set;

/**
 * Builds a {@link FormatSpec}, whose record gained a config validator in Elasticsearch 9.6.0. Build.gradle picks the
 * compat source set by esVersion.
 */
final class CompatFormats {

    private CompatFormats() {}

    /** The splunk format, and the extension of the per-bucket files {@link SplunkStorageProvider} lists. */
    static FormatSpec spec(String format, Set<String> configKeys) {
        return new FormatSpec(format, Set.of(SplunkFormatReader.EXTENSION), configKeys, null);
    }
}
