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
    private static final String ENDPOINT_KEY = "endpoint";
    /** What the S3 endpoint is made of: the AWS one is built from the region. */
    private static final Set<String> ENDPOINT_KEYS = Set.of(ENDPOINT_KEY, "region");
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
        checkDatasource(datasourceSettings);
        Map<String, DataSourceSetting> out = new HashMap<>();
        for (Map.Entry<String, Object> e : datasourceSettings.entrySet()) {
            out.put(e.getKey(), new DataSourceSetting(e.getValue(), SECRET_KEYS.contains(e.getKey())));
        }
        return out;
    }

    /** Throws for a setting that isn't one, and for an endpoint the cluster's settings refuse ({@link EndpointPolicy}). */
    static void checkDatasource(Map<String, Object> datasourceSettings) {
        ValidationException errors = new ValidationException();
        for (String key : datasourceSettings.keySet()) {
            if (KEYS.contains(key) == false) {
                errors.addValidationError("unknown setting [" + key + "] for data source type [splunk]; recognised: " + KEYS);
            }
        }
        // Refused here already, not only on the datasets that use it.
        Object endpoint = datasourceSettings.get(ENDPOINT_KEY);
        if (endpoint != null && endpoint.toString().isEmpty() == false) {
            try {
                EndpointPolicy.current().check(endpoint.toString());
            } catch (IllegalArgumentException e) {
                errors.addValidationError(e.getMessage());
            }
        }
        if (errors.validationErrors().isEmpty() == false) {
            throw errors;
        }
    }

    @Override
    public Map<String, Object> validateDataset(
        Map<String, DataSourceSetting> datasourceSettings,
        String resource,
        Map<String, Object> datasetSettings
    ) {
        // The data source's endpoint and region say where a dataset that sets neither is read from, which the
        // cluster's settings may not allow (EndpointPolicy).
        Map<String, Object> inherited = new HashMap<>();
        if (datasourceSettings != null) {
            for (String key : ENDPOINT_KEYS) {
                DataSourceSetting value = datasourceSettings.get(key);
                if (value != null && value.rawValue() != null) {
                    inherited.put(key, value.rawValue());
                }
            }
        }
        return validateDataset(resource, datasetSettings, inherited);
    }

    /** @param inherited the data source's {@code endpoint} and {@code region}, where it sets them */
    static Map<String, Object> validateDataset(String resource, Map<String, Object> datasetSettings, Map<String, Object> inherited) {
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
                Map<String, Object> effective = new HashMap<>(settings);
                effective.put(SplunkConfig.DATASOURCE_ENVELOPE_KEY, inherited);
                SplunkConfig.parse(resource, effective);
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
