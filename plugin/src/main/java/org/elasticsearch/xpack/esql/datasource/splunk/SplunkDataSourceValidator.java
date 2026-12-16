/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.common.ValidationException;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * CRUD-time validator for the {@code splunk} data source type. Registering it is what makes
 * {@code PUT /_query/data_source} accept {@code "type": "splunk"}.
 */
final class SplunkDataSourceValidator implements DataSourceValidator {

    /** Anything settable on the data source is also settable (and overridable) per dataset. */
    private static final Set<String> KEYS = SplunkConfig.USER_KEYS;

    static final String FORMAT_KEY = "format";
    /** What Kibana's Data Federation UI may send as a dataset's format: "auto" or nothing. */
    private static final Set<String> NO_FORMAT = Set.of("", "auto");

    // As with the ClickHouse connector on 9.5.4: secret=true settings reach plugins still
    // encrypted, so nothing is marked secret. Put credentials on the dataset (see README).
    private static final Set<String> SECRET_KEYS = Set.of();

    @Override
    public String type() {
        return SplunkConfig.TYPE;
    }

    @Override
    public Map<String, DataSourceSetting> validateDatasource(Map<String, Object> datasourceSettings) {
        if (datasourceSettings == null || datasourceSettings.isEmpty()) {
            return Map.of();
        }
        ValidationException errors = new ValidationException();
        Map<String, DataSourceSetting> out = new HashMap<>();
        for (Map.Entry<String, Object> e : datasourceSettings.entrySet()) {
            if (KEYS.contains(e.getKey()) == false) {
                errors.addValidationError("unknown setting [" + e.getKey() + "] for data source type [splunk]; recognised: " + KEYS);
                continue;
            }
            out.put(e.getKey(), new DataSourceSetting(e.getValue(), SECRET_KEYS.contains(e.getKey())));
        }
        if (errors.validationErrors().isEmpty() == false) {
            throw errors;
        }
        return out;
    }

    @Override
    public Map<String, Object> validateDataset(
        Map<String, DataSourceSetting> datasourceSettings,
        String resource,
        Map<String, Object> datasetSettings
    ) {
        ValidationException errors = new ValidationException();
        if (SplunkConfig.handles(resource) == false) {
            errors.addValidationError(
                "dataset resource must be splunkfs:///path/** or splunks3://bucket/prefix/**, got [" + resource + "]"
            );
        } else if (resource.contains("**") == false) {
            // The file source reads a resource without a pattern as one object; "**" makes it list the bucket tree.
            String root = SplunkConfig.rootOf(resource);
            errors.addValidationError(
                "dataset resource must end with /** to read every bucket under it: [" + root + "/**], got [" + resource + "]"
            );
        }
        Map<String, Object> settings = new HashMap<>();
        Map<String, Object> framework = new HashMap<>();
        if (datasetSettings != null) {
            for (Map.Entry<String, Object> e : datasetSettings.entrySet()) {
                String key = e.getKey();
                if (key.equals(FORMAT_KEY)) {
                    String format = e.getValue() == null ? "" : e.getValue().toString().trim();
                    if (NO_FORMAT.contains(format) == false && format.equals(SplunkFormatReader.FORMAT) == false) {
                        errors.addValidationError(
                            "[format] of a splunk dataset is always [" + SplunkFormatReader.FORMAT + "] (or auto), got [" + format + "]"
                        );
                    }
                    continue;
                }
                if (key.equals(SplunkConfig.ROOT_KEY)) {
                    continue;                       // set below, from the resource
                }
                if (SplunkConfig.FRAMEWORK_KEYS.contains(key)) {
                    framework.put(key, e.getValue());   // Elasticsearch's own, kept as it is
                    continue;
                }
                if (KEYS.contains(key) == false) {
                    errors.addValidationError("unknown dataset setting [" + key + "] for data source type [splunk]; recognised: " + KEYS);
                    continue;
                }
                settings.put(key, e.getValue());
            }
        }
        if (errors.validationErrors().isEmpty()) {
            try {
                SplunkConfig.parse(resource, settings);
            } catch (IllegalArgumentException e) {
                errors.addValidationError(e.getMessage());
            }
        }
        if (errors.validationErrors().isEmpty() == false) {
            throw errors;
        }
        // The file source picks the reader by format (there is no file extension to go by), and the reader on a data
        // node only sees one journal's path: it needs the dataset's root for index_pattern and field sampling.
        settings.putAll(framework);
        settings.put(FORMAT_KEY, SplunkFormatReader.FORMAT);
        settings.put(SplunkConfig.ROOT_KEY, SplunkConfig.rootOf(resource));
        return Map.copyOf(settings);
    }
}
