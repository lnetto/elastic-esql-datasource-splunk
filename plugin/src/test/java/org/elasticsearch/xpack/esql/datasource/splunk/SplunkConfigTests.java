/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.common.ValidationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SplunkConfigTests {

    /** As the cluster settings are once plain http is allowed (the e2e's S3 server): see {@link EndpointPolicyTests}. */
    @BeforeEach
    void allowHttp() {
        EndpointPolicy.set(List.of(), true);
    }

    @AfterEach
    void defaults() {
        EndpointPolicy.set(List.of(), false);
    }

    @Test
    void rootDropsTheGlob() {
        assertEquals("splunks3://b/volume", SplunkConfig.rootOf("splunks3://b/volume/**"));
        assertEquals("splunks3://b/volume", SplunkConfig.rootOf("splunks3://b/volume/*/db/**"));
        assertEquals("splunks3://b", SplunkConfig.rootOf("splunks3://b/**"));
        assertEquals("splunkfs:///mnt/splunk/frozen", SplunkConfig.rootOf("splunkfs:///mnt/splunk/frozen/**"));
        assertEquals("splunkfs:///mnt/splunk", SplunkConfig.rootOf("splunkfs:///mnt/splunk/"));
        assertEquals("splunks3://b/volume", SplunkConfig.rootOf("splunks3://b/volume"));
    }

    @Test
    void parsesAResourceAsItsRoot() {
        SplunkConfig s3 = SplunkConfig.parse("splunks3://b/volume/**", Map.of("endpoint", "http://s3:8333"));
        assertEquals("b/volume", s3.root());
        assertEquals("volume", s3.rootName());
        assertTrue(s3.s3PathStyle());
        SplunkConfig fs = SplunkConfig.parse("splunkfs:///mnt/splunk/e2e_fs/**", Map.of());
        assertEquals("/mnt/splunk/e2e_fs", fs.root());
        assertEquals("e2e_fs", fs.rootName());
        // a null location falls back to the root the validator stored
        assertEquals("b/volume", SplunkConfig.parse(null, Map.of(SplunkConfig.ROOT_KEY, "splunks3://b/volume")).root());
    }

    @Test
    void frameworkKeysAreNotSettings() {
        Map<String, Object> raw = new HashMap<>();
        raw.put("schema_resolution", "first_file_wins");
        raw.put("_dataset", "x");
        raw.put("index", "main");
        raw.put("_datasource", Map.of("region", "eu-west-1", "index", "other"));
        Map<String, Object> eff = SplunkConfig.effective(raw);
        assertEquals(Map.of("index", "main", "region", "eu-west-1"), eff);
    }

    @Test
    void validatorStoresFormatAndRoot() {
        SplunkDataSourceValidator v = new SplunkDataSourceValidator();
        Map<String, Object> out = v.validateDataset(Map.of(), "splunks3://b/volume/**", Map.of("access_key", "k", "format", "auto"));
        assertEquals("splunk", out.get("format"));
        assertEquals("splunks3://b/volume", out.get(SplunkConfig.ROOT_KEY));
        assertEquals("k", out.get("access_key"));
        // Elasticsearch's own keys pass through untouched
        assertEquals("x", v.validateDataset(Map.of(), "splunks3://b/v/**", Map.of("schema_resolution", "x")).get("schema_resolution"));
    }

    @Test
    void validatorWantsAPattern() {
        SplunkDataSourceValidator v = new SplunkDataSourceValidator();
        ValidationException e = assertThrows(ValidationException.class, () -> v.validateDataset(Map.of(), "splunks3://b/volume", Map.of()));
        assertTrue(e.getMessage().contains("[splunks3://b/volume/**]"), e.getMessage());
        assertThrows(ValidationException.class, () -> v.validateDataset(Map.of(), "s3://b/volume/**", Map.of()));
        assertThrows(ValidationException.class, () -> v.validateDataset(Map.of(), "splunks3://b/v/**", Map.of("format", "parquet")));
        assertThrows(ValidationException.class, () -> v.validateDataset(Map.of(), "splunks3://b/v/**", Map.of("bogus", "1")));
        assertThrows(ValidationException.class, () -> v.validateDataset(Map.of(), "splunks3://b/v/**", Map.of("index_pattern", "no-group")));
        assertFalse(SplunkConfig.isGlob("splunks3://b/volume"));
    }

    @Test
    void toStringLeavesTheSecretsOut() {
        SplunkConfig cfg = SplunkConfig.parse(
            "splunks3://b/volume/**",
            Map.of("access_key", "AKIAEXAMPLE", "secret_key", "wJalrXUtnFEMI", "session_token", "FwoGZXIvYXdzEB")
        );
        String s = cfg.toString();
        assertFalse(s.contains("wJalrXUtnFEMI"), s);
        assertFalse(s.contains("FwoGZXIvYXdzEB"), s);
        assertTrue(s.contains("splunks3://b/volume"), s);
        assertTrue(s.contains("AKIAEXAMPLE"), s);
        // nothing to hide, and nothing that reads as if there were
        assertFalse(SplunkConfig.parse("splunkfs:///mnt/splunk/**", Map.of()).toString().contains("secretKey=<set>"));
    }

    @Test
    void connectTimeoutIsKeptInRange() {
        assertEquals(5_000, SplunkConfig.parse("splunks3://b/v/**", Map.of()).connectTimeout().toMillis());
        assertEquals(250, SplunkConfig.parse("splunks3://b/v/**", Map.of("connect_timeout_ms", 250)).connectTimeout().toMillis());
        assertEquals(100, SplunkConfig.parse("splunks3://b/v/**", Map.of("connect_timeout_ms", 1)).connectTimeout().toMillis());
        assertEquals(100, SplunkConfig.parse("splunks3://b/v/**", Map.of("connect_timeout_ms", -5)).connectTimeout().toMillis());
        assertEquals(120_000, SplunkConfig.parse("splunks3://b/v/**", Map.of("connect_timeout_ms", "86400000")).connectTimeout().toMillis());
    }

    @Test
    void readTimeoutIsKeptInRange() {
        assertEquals(60_000, SplunkConfig.parse("splunks3://b/v/**", Map.of()).readTimeout().toMillis());
        assertEquals(5_000, SplunkConfig.parse("splunks3://b/v/**", Map.of("read_timeout_ms", 5_000)).readTimeout().toMillis());
        assertEquals(1_000, SplunkConfig.parse("splunks3://b/v/**", Map.of("read_timeout_ms", 0)).readTimeout().toMillis());
        assertEquals(1_000, SplunkConfig.parse("splunks3://b/v/**", Map.of("read_timeout_ms", -1)).readTimeout().toMillis());
        assertEquals(600_000, SplunkConfig.parse("splunks3://b/v/**", Map.of("read_timeout_ms", "86400000")).readTimeout().toMillis());
        // a data source or dataset may set it
        SplunkDataSourceValidator.checkDatasource(Map.of("read_timeout_ms", 30_000));
        new SplunkDataSourceValidator().validateDataset(Map.of(), "splunks3://b/v/**", Map.of("read_timeout_ms", 30_000));
    }
}
