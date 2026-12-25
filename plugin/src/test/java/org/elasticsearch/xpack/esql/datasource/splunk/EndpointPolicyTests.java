/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xpack.esql.datasource.splunk.EndpointPolicy.HostPattern;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The cluster settings that say which S3 endpoints a dataset may name, wherever they are checked. */
class EndpointPolicyTests {

    static {
        // Elasticsearch classes log; outside a node, logging needs setting up first
        LogConfigurator.configureESLogging();
    }

    private static final String S3 = "splunks3://b/volume/**";

    @AfterEach
    void defaults() {
        EndpointPolicy.set(List.of(), false);
    }

    private static void allow(boolean http, String... patterns) {
        EndpointPolicy.set(Stream.of(patterns).map(HostPattern::parse).toList(), http);
    }

    private static String refused(String endpoint) {
        return assertThrows(IllegalArgumentException.class, () -> EndpointPolicy.current().check(endpoint)).getMessage();
    }

    @Test
    void hostPatterns() {
        HostPattern exact = HostPattern.parse(" S3.Example.COM. ");
        assertTrue(exact.matches("s3.example.com", 443));
        assertTrue(exact.matches("S3.EXAMPLE.com.", 9000));
        assertFalse(exact.matches("x.s3.example.com", 443));
        assertFalse(exact.matches("s3.example.com.evil.net", 443));
        assertEquals("s3.example.com", exact.toString());

        HostPattern wildcard = HostPattern.parse("*.amazonaws.com");
        assertTrue(wildcard.matches("s3.eu-west-1.amazonaws.com", 443));
        assertTrue(wildcard.matches("s3.AmazonAWS.com", 443));
        assertFalse(wildcard.matches("amazonaws.com", 443), "the suffix itself is another host");
        assertFalse(wildcard.matches("evilamazonaws.com", 443));
        assertFalse(wildcard.matches("s3.amazonaws.com.evil.net", 443));
        assertEquals("*.amazonaws.com", wildcard.toString());

        HostPattern withPort = HostPattern.parse("minio.internal:9000");
        assertTrue(withPort.matches("minio.internal", 9000));
        assertFalse(withPort.matches("minio.internal", 9001));
        assertTrue(HostPattern.parse("*.internal:9000").matches("minio.internal", 9000));
        assertFalse(HostPattern.parse("*.internal:9000").matches("minio.internal", 443));

        assertTrue(HostPattern.parse("10.0.0.5").matches("10.0.0.5", 80));
        assertFalse(HostPattern.parse("10.0.0.5").matches("10.0.0.50", 80));
        assertTrue(HostPattern.parse("[::1]:9000").matches("[::1]", 9000));
        assertFalse(HostPattern.parse("[::1]:9000").matches("[::1]", 9001));
        assertTrue(HostPattern.parse("[::1]").matches("[::1]", 9001));
        assertEquals("[::1]:9000", HostPattern.parse("[::1]:9000").toString());

        for (String bad : List.of("", " ", "*", "*.", "s3.*.com", "*s3.example.com", "https://s3.example.com", "s3.example.com/path",
            "user@s3.example.com", "s3.example.com:", "s3.example.com:0", "s3.example.com:65536", "s3.example.com:http", "::1", "[::1",
            "[::1]9000")) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> HostPattern.parse(bad), bad);
            assertTrue(e.getMessage().contains(EndpointPolicy.ALLOWED_ENDPOINTS_KEY), e.getMessage());
        }
    }

    @Test
    void plainHttpIsRefusedUnlessAllowed() {
        // the defaults: any host, https only
        assertEquals("s3.example.com", EndpointPolicy.current().check("https://s3.example.com").getHost());
        String message = refused("http://minio.internal:9000");
        assertTrue(message.contains("plain http") && message.contains(EndpointPolicy.ALLOW_INSECURE_HTTP_KEY), message);
        assertTrue(refused("HTTP://minio.internal:9000").contains(EndpointPolicy.ALLOW_INSECURE_HTTP_KEY));
        allow(true);
        assertEquals(9000, EndpointPolicy.current().check("http://minio.internal:9000").getPort());
    }

    @Test
    void onlyHttpUrlsWithAHostAreEndpoints() {
        allow(true);
        assertTrue(refused("ftp://s3.example.com").contains("https://"));
        assertTrue(refused("file:///etc/passwd").contains("https://"));
        assertTrue(refused("s3.example.com:9000").contains("https://"));
        assertTrue(refused("s3.example.com").contains("https://"));
        assertTrue(refused("https:///path").contains("needs a host"));
        assertTrue(refused("http://my_minio:9000").contains("needs a host"), "java.net.URI finds no host in such a name");
        assertTrue(refused("http://bad host").contains("not a valid URL"));
    }

    @Test
    void hostsOutsideTheAllowListAreRefused() {
        allow(true, "*.amazonaws.com", "minio.internal:9000");
        EndpointPolicy policy = EndpointPolicy.current();
        policy.check("https://s3.eu-west-1.amazonaws.com");
        policy.check("http://minio.internal:9000");
        policy.check("https://MINIO.internal:9000/");
        String message = refused("https://minio.internal");
        assertTrue(message.contains("[minio.internal:443]") && message.contains(EndpointPolicy.ALLOWED_ENDPOINTS_KEY), message);
        assertTrue(refused("http://169.254.169.254/latest/meta-data").contains("[169.254.169.254:80]"));
        assertTrue(refused("http://localhost:9200").contains(EndpointPolicy.ALLOWED_ENDPOINTS_KEY));
        // what counts is the host the request goes to, not what the URL looks like
        assertTrue(refused("https://s3.amazonaws.com@evil.example").contains("[evil.example:443]"));
        assertTrue(refused("https://evil.example/s3.amazonaws.com").contains("[evil.example:443]"));
        assertTrue(refused("https://evil.example#.amazonaws.com").contains("[evil.example:443]"));
    }

    @Test
    void theAwsEndpointIsCheckedLikeAnyOther() {
        allow(false, "minio.internal");
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> SplunkConfig.parse(S3, Map.of("region", "eu-west-1")));
        assertTrue(e.getMessage().contains("[s3.eu-west-1.amazonaws.com:443]"), e.getMessage());
        allow(false, "*.amazonaws.com");
        assertEquals("https://s3.eu-west-1.amazonaws.com", SplunkConfig.parse(S3, Map.of("region", "eu-west-1")).s3Endpoint());
        assertEquals("https://s3.us-east-1.amazonaws.com", SplunkConfig.parse(S3, Map.of()).s3Endpoint());
        allow(false, "s3.eu-west-1.amazonaws.com");
        SplunkConfig.parse(S3, Map.of("region", "eu-west-1"));
        assertThrows(IllegalArgumentException.class, () -> SplunkConfig.parse(S3, Map.of()));
        // a region is the user's to set too: it can't be used to name another host
        allow(false, "*.amazonaws.com");
        for (String region : List.of("evil.example/x", "evil.example#", "evil.example:443/", "x@evil.example/", "evil.example?")) {
            assertThrows(IllegalArgumentException.class, () -> SplunkConfig.parse(S3, Map.of("region", region)), region);
        }
    }

    @Test
    void filesystemDatasetsHaveNoEndpoint() throws IOException {
        allow(false, "minio.internal");
        SplunkConfig.parse("splunkfs:///mnt/splunk/**", Map.of());
        SplunkConfig.parse("splunkfs:///mnt/splunk/**", Map.of("endpoint", "http://elsewhere:9000")).openStore().close();
        new SplunkDataSourceValidator().validateDataset(Map.of(), "splunkfs:///mnt/splunk/**", Map.of());
    }

    /**
     * Through the validator's own steps: a DataSourceSetting, which its two entry points take and return, doesn't load
     * outside a node.
     */
    @Test
    void validatorRefusesWhenCreated() {
        SplunkDataSourceValidator v = new SplunkDataSourceValidator();
        Map<String, Object> http = Map.of("endpoint", "http://s3:8333");
        // http, with the default settings
        ValidationException e = assertThrows(ValidationException.class, () -> v.validateDatasource(http));
        assertTrue(e.getMessage().contains(EndpointPolicy.ALLOW_INSECURE_HTTP_KEY), e.getMessage());
        e = assertThrows(ValidationException.class, () -> v.validateDataset(Map.of(), S3, http));
        assertTrue(e.getMessage().contains(EndpointPolicy.ALLOW_INSECURE_HTTP_KEY), e.getMessage());
        e = assertThrows(ValidationException.class, () -> SplunkDataSourceValidator.validateDataset(S3, Map.of(), http));
        assertTrue(e.getMessage().contains(EndpointPolicy.ALLOW_INSECURE_HTTP_KEY), e.getMessage());
        SplunkDataSourceValidator.checkDatasource(Map.of("endpoint", "https://s3.example.com", "region", "us-east-1"));
        SplunkDataSourceValidator.checkDatasource(Map.of("region", "us-east-1"));
        assertThrows(ValidationException.class, () -> SplunkDataSourceValidator.checkDatasource(Map.of("bogus", "1")));

        // a host outside the allow-list
        allow(true, "s3:8333");
        SplunkDataSourceValidator.checkDatasource(http);
        e = assertThrows(ValidationException.class, () -> v.validateDatasource(Map.of("endpoint", "http://other:8333")));
        assertTrue(e.getMessage().contains(EndpointPolicy.ALLOWED_ENDPOINTS_KEY), e.getMessage());
        e = assertThrows(
            ValidationException.class,
            () -> SplunkDataSourceValidator.validateDataset(S3, Map.of("endpoint", "http://other:8333"), http)
        );
        assertTrue(e.getMessage().contains("[other:8333]"), e.getMessage());
        // the data source's endpoint is the dataset's when it sets none: not AWS, which this list would refuse
        Map<String, Object> stored = SplunkDataSourceValidator.validateDataset(S3, Map.of("access_key", "k"), http);
        assertEquals(Map.of("access_key", "k", "format", "splunk", SplunkConfig.ROOT_KEY, "splunks3://b/volume"), stored);
        e = assertThrows(ValidationException.class, () -> v.validateDataset(Map.of(), S3, Map.of()));
        assertTrue(e.getMessage().contains("[s3.us-east-1.amazonaws.com:443]"), e.getMessage());
        e = assertThrows(
            ValidationException.class,
            () -> SplunkDataSourceValidator.validateDataset(S3, Map.of(), Map.of("region", "eu-west-1"))
        );
        assertTrue(e.getMessage().contains("[s3.eu-west-1.amazonaws.com:443]"), e.getMessage());
    }

    /** A dataset made while its endpoint was allowed stops reading when it no longer is, before anything is sent. */
    @Test
    void checkedAgainWhenRead() throws IOException {
        try (FakeS3 s3 = new FakeS3()) {
            s3.put("policy/vol/idx/db/db_2_1_0/rawdata/journal.gz", new byte[1]);
            Map<String, Object> config = Map.of("endpoint", s3.endpoint(), "access_key", "k", "secret_key", "s");
            allow(true);
            SplunkConfig parsed = SplunkConfig.parse("splunks3://policy/vol/**", config);
            SplunkStorageProvider provider = new SplunkStorageProvider(config);
            provider.listObjects(StoragePath.of("splunks3://policy/vol/"), true).close();
            int requests = s3.requests.get();
            assertTrue(requests > 0);

            for (Runnable tighten : List.<Runnable>of(() -> allow(false), () -> allow(true, "*.amazonaws.com"))) {
                tighten.run();
                RuntimeException e = assertThrows(
                    RuntimeException.class,
                    () -> provider.listObjects(StoragePath.of("splunks3://policy/vol/"), true)
                );
                assertTrue(e.getMessage().contains("esql.datasource.splunk.allow"), e.getMessage());
                StoragePath journal = StoragePath.of("splunks3://policy/vol/idx/db/db_2_1_0/rawdata/" + SplunkStorageProvider.JOURNAL);
                e = assertThrows(RuntimeException.class, () -> provider.newObject(journal).newStream(0, -1));
                assertTrue(e.getMessage().contains("esql.datasource.splunk.allow"), e.getMessage());
                SplunkFormatReader reader = new SplunkFormatReader(null, config, null, null);
                e = assertThrows(RuntimeException.class, () -> reader.metadata(provider.newObject(journal)));
                assertTrue(e.getMessage().contains("esql.datasource.splunk.allow"), e.getMessage());
                // a config parsed before the settings changed opens no store either
                assertThrows(IllegalArgumentException.class, parsed::openStore);
                assertEquals(requests, s3.requests.get(), "nothing is sent to an endpoint that is not allowed");
            }
        }
    }

    @Test
    void settingsAreDynamicNodeSettings() {
        List<Setting<?>> settings = new SplunkDataSourcePlugin().getSettings();
        assertEquals(List.of(EndpointPolicy.ALLOWED_ENDPOINTS, EndpointPolicy.ALLOW_INSECURE_HTTP), settings);
        for (Setting<?> setting : settings) {
            assertTrue(setting.isDynamic() && setting.hasNodeScope(), setting.getKey());
        }
        assertEquals("esql.datasource.splunk.allowed_endpoints", EndpointPolicy.ALLOWED_ENDPOINTS.getKey());
        assertEquals("esql.datasource.splunk.allow_insecure_http", EndpointPolicy.ALLOW_INSECURE_HTTP.getKey());
        assertEquals(List.of(), EndpointPolicy.ALLOWED_ENDPOINTS.get(Settings.EMPTY));
        assertFalse(EndpointPolicy.ALLOW_INSECURE_HTTP.get(Settings.EMPTY));
        Settings bad = Settings.builder().putList(EndpointPolicy.ALLOWED_ENDPOINTS_KEY, "https://s3.example.com").build();
        assertThrows(IllegalArgumentException.class, () -> EndpointPolicy.ALLOWED_ENDPOINTS.get(bad));
    }

    /** What the plugin does with a node's cluster settings: take them as they are, and follow updates. */
    @Test
    void followsTheClusterSettings() {
        ClusterSettings cluster = new ClusterSettings(Settings.EMPTY, new HashSet<>(new SplunkDataSourcePlugin().getSettings()));
        EndpointPolicy.set(List.of(HostPattern.parse("left.over")), true);
        EndpointPolicy.watch(cluster);
        assertEquals(new EndpointPolicy(List.of(), false), EndpointPolicy.current());

        cluster.applySettings(
            Settings.builder()
                .putList(EndpointPolicy.ALLOWED_ENDPOINTS_KEY, "*.amazonaws.com", "minio.internal:9000")
                .put(EndpointPolicy.ALLOW_INSECURE_HTTP_KEY, true)
                .build()
        );
        assertTrue(EndpointPolicy.current().allowInsecureHttp());
        assertEquals(
            List.of("*.amazonaws.com", "minio.internal:9000"),
            EndpointPolicy.current().allowed().stream().map(Object::toString).toList()
        );
        assertTrue(refused("https://s3.example.com").contains(EndpointPolicy.ALLOWED_ENDPOINTS_KEY));
        EndpointPolicy.current().check("http://minio.internal:9000");

        // a list with an entry that isn't a host is refused whole, and changes nothing
        Settings bad = Settings.builder().putList(EndpointPolicy.ALLOWED_ENDPOINTS_KEY, "minio.internal", "http://x").build();
        assertThrows(IllegalArgumentException.class, () -> cluster.applySettings(bad));
        assertEquals(2, EndpointPolicy.current().allowed().size());

        // a setting that is removed is back at its default
        cluster.applySettings(Settings.builder().putList(EndpointPolicy.ALLOWED_ENDPOINTS_KEY, "minio.internal").build());
        assertEquals(new EndpointPolicy(List.of(HostPattern.parse("minio.internal")), false), EndpointPolicy.current());
        cluster.applySettings(Settings.EMPTY);
        assertEquals(new EndpointPolicy(List.of(), false), EndpointPolicy.current());

        // what elasticsearch.yml says is there from the start
        Settings node = Settings.builder().put(EndpointPolicy.ALLOW_INSECURE_HTTP_KEY, true).putList(EndpointPolicy.ALLOWED_ENDPOINTS_KEY, "s3:8333").build();
        EndpointPolicy.watch(new ClusterSettings(node, new HashSet<>(new SplunkDataSourcePlugin().getSettings())));
        assertEquals(new EndpointPolicy(List.of(HostPattern.parse("s3:8333")), true), EndpointPolicy.current());
    }
}
