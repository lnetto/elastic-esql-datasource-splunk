/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Registers the Splunk bucket reader for ES|QL: query frozen and SmartStore Splunk buckets in place with
 * {@code FROM <dataset>}, decoding {@code rawdata/journal} (gzip, zstd or lz4) on the fly. Schemes:
 * {@code splunkfs://} (shared filesystem) and {@code splunks3://} (S3 and S3-compatible storage).
 *
 * <p>Datasets are read through Elasticsearch's file source: {@link SplunkStorageProvider} lists a bucket tree as one
 * "file" per bucket (its journal) and {@link SplunkFormatReader} decodes a journal into rows. Elasticsearch 9.5.6 and
 * later refuse a connector for {@code FROM <dataset>} (elastic/elasticsearch#162545).
 *
 * <p>Requires {@code esql.federation.enabled: true} on every node.
 */
public class SplunkDataSourcePlugin extends Plugin implements DataSourcePlugin {

    private static final Set<String> SCHEMES = Set.of(SplunkConfig.FS_SCHEME, SplunkConfig.S3_SCHEME);

    /** The cluster settings saying which S3 endpoints a dataset may name ({@link EndpointPolicy}). */
    @Override
    public List<Setting<?>> getSettings() {
        return List.of(EndpointPolicy.ALLOWED_ENDPOINTS, EndpointPolicy.ALLOW_INSECURE_HTTP);
    }

    /** No components: this is where a plugin gets the cluster settings, on every node, before any query runs. */
    @Override
    public Collection<?> createComponents(PluginServices services) {
        EndpointPolicy.watch(services.clusterService().getClusterSettings());
        return List.of();
    }

    @Override
    public Set<String> supportedSchemes() {
        return SCHEMES;
    }

    @Override
    public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
        StorageProviderFactory factory = SplunkStorageProvider.factory();
        return Map.of(SplunkConfig.FS_SCHEME, factory, SplunkConfig.S3_SCHEME, factory);
    }

    @Override
    public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
        return Map.of(SplunkFormatReader.FORMAT, (s, blockFactory) -> new SplunkFormatReader(blockFactory, Map.of(), null, null));
    }

    @Override
    public Set<FormatSpec> formatSpecs() {
        return Set.of(CompatFormats.spec(SplunkFormatReader.FORMAT, SplunkConfig.READER_KEYS));
    }

    @Override
    public Map<String, DataSourceValidator> datasourceValidators(Settings settings) {
        DataSourceValidator validator = new SplunkDataSourceValidator();
        return Map.of(validator.type(), validator);
    }
}
