/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Parsed location + settings for a Splunk bucket dataset.
 *
 * <pre>
 *   splunkfs:///abs/path/under/path.repo      frozen archive / bucket tree on a shared filesystem
 *   splunks3://&lt;s3-bucket&gt;/&lt;prefix&gt;           SmartStore remote volume (or frozen buckets in S3)
 * </pre>
 */
record SplunkConfig(
    String location,
    String scheme,
    String root,
    String index,
    long earliest,
    long latest,
    List<String> fields,
    boolean autoFields,
    Pattern indexPattern,
    String timestampField,
    String s3Endpoint,
    String s3Region,
    boolean s3PathStyle,
    String accessKey,
    String secretKey,
    String sessionToken,
    Duration connectTimeout,
    Duration requestTimeout,
    Duration readTimeout
) {

    /**
     * Without the secret key and session token, which a record's own toString would put into any message or log line
     * it ends up in.
     */
    @Override
    public String toString() {
        return "SplunkConfig[location=" + location + ", index=" + index + ", earliest=" + earliest + ", latest=" + latest
            + ", fields=" + fields + ", autoFields=" + autoFields + ", indexPattern=" + indexPattern + ", timestampField=" + timestampField
            + ", s3Endpoint=" + s3Endpoint + ", s3Region=" + s3Region + ", s3PathStyle=" + s3PathStyle + ", accessKey=" + accessKey
            + ", secretKey=" + (secretKey == null ? null : "<set>") + ", sessionToken=" + (sessionToken == null ? null : "<set>")
            + ", connectTimeout=" + connectTimeout + ", requestTimeout=" + requestTimeout + ", readTimeout=" + readTimeout + "]";
    }

    static final String FS_SCHEME = "splunkfs";
    static final String S3_SCHEME = "splunks3";
    static final String TYPE = "splunk";
    static final String AUTO_FIELDS = "auto";
    static final String NO_FIELDS = "none";

    /** Key under which the resolver nests the parent data source's settings. */
    static final String DATASOURCE_ENVELOPE_KEY = "_datasource";
    /**
     * The dataset's bucket root ({@code resource} without its glob), stored on every dataset by the validator: the
     * format reader on a data node only sees one journal's path, and needs the root for {@code index_pattern} and for
     * sampling indexed-field names across the whole dataset.
     */
    static final String ROOT_KEY = "bucket_root";

    static final Set<String> S3_KEYS = Set.of(
        "endpoint",
        "region",
        "path_style",
        "access_key",
        "secret_key",
        "session_token",
        "connect_timeout_ms",
        "request_timeout_ms",
        "read_timeout_ms"
    );
    /** What decides which buckets a dataset has, and the index each one reports. */
    static final Set<String> LISTING_KEYS = Set.of("index", "index_pattern", "earliest", "latest");
    static final Set<String> READ_KEYS = Set.of("index", "index_pattern", "timestamp_field", "earliest", "latest", "fields");
    /** Every key a user may set, on the data source or the dataset. */
    static final Set<String> USER_KEYS;
    /** The keys the storage provider reads (the file source's storage config). */
    static final Set<String> STORAGE_KEYS;
    /** The keys the format reader reads: it lists and samples buckets for the schema too, so it needs the S3 keys. */
    static final Set<String> READER_KEYS;
    static {
        Set<String> user = new LinkedHashSet<>(S3_KEYS);
        user.addAll(READ_KEYS);
        USER_KEYS = Set.copyOf(user);
        Set<String> storage = new LinkedHashSet<>(S3_KEYS);
        storage.addAll(LISTING_KEYS);
        storage.add(ROOT_KEY);
        STORAGE_KEYS = Set.copyOf(storage);
        Set<String> reader = new LinkedHashSet<>(USER_KEYS);
        reader.add(ROOT_KEY);
        READER_KEYS = Set.copyOf(reader);
    }

    /** {@code connect_timeout_ms} is kept in this range: each distinct value has an HTTP client of its own. */
    static final long MIN_CONNECT_TIMEOUT_MS = 100;
    static final long MAX_CONNECT_TIMEOUT_MS = 120_000;
    /**
     * {@code read_timeout_ms}, how long a response body may send nothing, is kept in this range: there is always a
     * limit, or an endpoint that stops sending would hold a query open for good.
     */
    static final long MIN_READ_TIMEOUT_MS = 1_000;
    static final long MAX_READ_TIMEOUT_MS = 600_000;

    /** Internal names for the two built-in timestamps (timestamp_field also accepts their column names). */
    static final String TIME = "_time";
    static final String INDEX_TIME = "_indextime";

    static boolean handles(String location) {
        return location != null && (location.startsWith(FS_SCHEME + "://") || location.startsWith(S3_SCHEME + "://"));
    }

    /** Characters that make a resource a pattern for Elasticsearch's file source (StoragePath.GLOB_METACHARACTERS). */
    private static final String GLOB_CHARS = "*?[{";

    /** Whether a resource is a pattern, which the file source lists rather than reads as one object. */
    static boolean isGlob(String resource) {
        return firstGlobChar(resource) >= 0;
    }

    private static int firstGlobChar(String s) {
        int first = -1;
        for (int i = 0; i < GLOB_CHARS.length(); i++) {
            int at = s.indexOf(GLOB_CHARS.charAt(i));
            if (at >= 0 && (first < 0 || at < first)) {
                first = at;
            }
        }
        return first;
    }

    /**
     * The bucket root of a resource: everything before the directory holding the first glob character, without a
     * trailing slash ({@code splunks3://b/volume/**} → {@code splunks3://b/volume}). The file source lists the same
     * prefix. A resource without a glob is its own root.
     */
    static String rootOf(String resource) {
        int glob = firstGlobChar(resource);
        String root = glob < 0 ? resource : resource.substring(0, Math.max(resource.lastIndexOf('/', glob), 0));
        while (root.endsWith("/") && root.endsWith(":///") == false && root.endsWith("://") == false) {
            root = root.substring(0, root.length() - 1);
        }
        return root;
    }

    /**
     * Keys Elasticsearch adds to every dataset's config itself, without the leading underscore its other framework
     * keys have: 9.6.0 fills in {@code schema_resolution} (a file-format option) for datasets that don't set it.
     * Never this plugin's to read, and never reported as unknown.
     */
    static final Set<String> FRAMEWORK_KEYS = Set.of("schema_resolution");

    /**
     * Effective config: the _datasource envelope flattened underneath dataset/query-level keys
     * (which win), with _-prefixed internal bookkeeping and {@link #FRAMEWORK_KEYS} dropped.
     */
    static Map<String, Object> effective(Map<String, Object> config) {
        if (config == null || config.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> out = new HashMap<>();
        if (config.get(DATASOURCE_ENVELOPE_KEY) instanceof Map<?, ?> ds) {
            for (Map.Entry<?, ?> e : ds.entrySet()) {
                out.put(String.valueOf(e.getKey()), e.getValue());
            }
        }
        for (Map.Entry<String, Object> e : config.entrySet()) {
            if (e.getKey().startsWith("_") == false && FRAMEWORK_KEYS.contains(e.getKey()) == false) {
                out.put(e.getKey(), e.getValue());
            }
        }
        return out;
    }

    /**
     * The settings for the bucket tree at {@code location}: a bucket root, or a resource whose glob is dropped
     * ({@link #rootOf}). With a null location, the root the validator stored ({@link #ROOT_KEY}).
     */
    static SplunkConfig parse(String location, Map<String, Object> rawConfig) {
        Map<String, Object> config = effective(rawConfig);
        if (location == null) {
            location = str(config, ROOT_KEY, null);
        }
        if (location != null) {
            location = rootOf(location);
        }
        if (handles(location) == false) {
            throw new IllegalArgumentException(
                "Splunk bucket location must be splunkfs:///path or splunks3://bucket/prefix, got [" + location + "]"
            );
        }
        URI uri = URI.create(location);
        String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
        String root;
        if (scheme.equals(FS_SCHEME)) {
            if (uri.getHost() != null && uri.getHost().isEmpty() == false) {
                throw new IllegalArgumentException("splunkfs locations take an absolute path: splunkfs:///path, got [" + location + "]");
            }
            root = uri.getPath();
            if (root != null && root.length() > 1 && root.endsWith("/")) {
                root = root.substring(0, root.length() - 1);
            }
            if (root == null || root.startsWith("/") == false) {
                throw new IllegalArgumentException("splunkfs location needs an absolute path, got [" + location + "]");
            }
        } else {
            if (uri.getHost() == null || uri.getHost().isBlank()) {
                throw new IllegalArgumentException("splunks3 location needs an S3 bucket: splunks3://bucket/prefix, got [" + location + "]");
            }
            String path = uri.getPath() == null ? "" : uri.getPath();
            while (path.endsWith("/")) {
                path = path.substring(0, path.length() - 1);
            }
            root = uri.getHost() + path;   // "<s3bucket>/<prefix>"
        }

        // fields: "auto" (default) discovers indexed fields from a sample; "none" exposes none;
        // a list names them explicitly; "auto,extra" does both.
        List<String> fields = new ArrayList<>();
        boolean autoFields = false;
        String fieldList = str(config, "fields", AUTO_FIELDS);
        for (String f : fieldList.split(",")) {
            String name = f.trim();
            if (name.isEmpty() || name.equalsIgnoreCase(NO_FIELDS)) {
                continue;
            }
            if (name.equalsIgnoreCase(AUTO_FIELDS)) {
                autoFields = true;
                continue;
            }
            if (name.startsWith(SplunkSchema.FIELDS_PREFIX)) {
                name = name.substring(SplunkSchema.FIELDS_PREFIX.length());   // accept column or Splunk name
            }
            if (fields.contains(name) == false) {
                fields.add(name);
            }
        }

        String endpoint = str(config, "endpoint", null);
        String region = str(config, "region", "us-east-1");
        boolean pathStyle = bool(config, "path_style", endpoint != null);
        if (endpoint == null) {
            endpoint = "https://s3." + region + ".amazonaws.com";
        }
        if (scheme.equals(S3_SCHEME)) {
            // the AWS endpoint too: it is built from region, which is as much the user's to set as endpoint is
            EndpointPolicy.current().check(endpoint);
        }
        return new SplunkConfig(
            location,
            scheme,
            root,
            str(config, "index", null),
            epochSeconds(config.get("earliest")),
            epochSeconds(config.get("latest")),
            List.copyOf(fields),
            autoFields,
            indexPattern(str(config, "index_pattern", null)),
            timestampField(str(config, "timestamp_field", TIME)),
            endpoint,
            region,
            pathStyle,
            str(config, "access_key", null),
            str(config, "secret_key", null),
            str(config, "session_token", null),
            Duration.ofMillis(Math.max(MIN_CONNECT_TIMEOUT_MS, Math.min(MAX_CONNECT_TIMEOUT_MS, lng(config, "connect_timeout_ms", 5_000L)))),
            Duration.ofMillis(lng(config, "request_timeout_ms", 300_000L)),
            Duration.ofMillis(Math.max(MIN_READ_TIMEOUT_MS, Math.min(MAX_READ_TIMEOUT_MS, lng(config, "read_timeout_ms", 60_000L))))
        );
    }

    /**
     * Opens the bucket tree. For S3 the endpoint is checked against the cluster's {@link EndpointPolicy} once more,
     * before anything is sent to it: the settings may have changed since this config was parsed.
     *
     * @throws IllegalArgumentException when the endpoint is not allowed
     */
    BucketStore openStore() {
        if (scheme.equals(FS_SCHEME)) {
            return new FsBucketStore(Path.of(root));
        }
        URI endpoint = EndpointPolicy.current().check(s3Endpoint);
        int slash = root.indexOf('/');
        String bucket = slash < 0 ? root : root.substring(0, slash);
        String prefix = slash < 0 ? "" : root.substring(slash + 1);
        return new S3BucketStore(
            bucket,
            prefix,
            endpoint,
            s3PathStyle,
            s3Region,
            accessKey,
            secretKey,
            sessionToken,
            connectTimeout,
            requestTimeout,
            readTimeout
        );
    }

    /** Name of the root directory/prefix, used as the index fallback for flat layouts. */
    String rootName() {
        String r = root.endsWith("/") ? root.substring(0, root.length() - 1) : root;
        return BucketDiscovery.lastSegment(r);
    }

    // Objects.toString: values may be SecureString or numbers; a (String) cast would CCE.
    private static String str(Map<String, Object> config, String key, String fallback) {
        String s = Objects.toString(config.get(key), null);
        return s == null || s.isEmpty() ? fallback : s;
    }

    private static boolean bool(Map<String, Object> config, String key, boolean fallback) {
        Object v = config.get(key);
        return v == null ? fallback : Boolean.TRUE.equals(v) || "true".equalsIgnoreCase(Objects.toString(v));
    }

    private static long lng(Map<String, Object> config, String key, long fallback) {
        Object v = config.get(key);
        if (v == null) {
            return fallback;
        }
        return v instanceof Number n ? n.longValue() : Long.parseLong(Objects.toString(v).trim());
    }

    /**
     * Normalises timestamp_field: {@code _time}/{@code splunk.time} (event time, default),
     * {@code _indextime}/{@code splunk.index_time}, or an indexed field by Splunk name or column name.
     */
    private static String timestampField(String name) {
        return switch (name) {
            case TIME, SplunkSchema.TIMESTAMP, SplunkSchema.TIME -> TIME;
            case INDEX_TIME, SplunkSchema.INDEX_TIME -> INDEX_TIME;
            default -> name.startsWith(SplunkSchema.FIELDS_PREFIX) ? name.substring(SplunkSchema.FIELDS_PREFIX.length()) : name;
        };
    }

    private static Pattern indexPattern(String regex) {
        if (regex == null) {
            return null;
        }
        try {
            Pattern p = Pattern.compile(regex);
            if (p.matcher("").groupCount() < 1) {
                throw new IllegalArgumentException("index_pattern needs a capture group for the index name, got [" + regex + "]");
            }
            return p;
        } catch (PatternSyntaxException e) {
            throw new IllegalArgumentException("index_pattern is not a valid regex: " + e.getDescription());
        }
    }

    /** Epoch seconds from a number, a numeric string, or an ISO-8601 instant. */
    static long epochSeconds(Object v) {
        if (v == null) {
            return BucketDiscovery.UNKNOWN;
        }
        if (v instanceof Number n) {
            return n.longValue();
        }
        String s = Objects.toString(v).trim();
        if (s.isEmpty()) {
            return BucketDiscovery.UNKNOWN;
        }
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            try {
                return Instant.parse(s).getEpochSecond();
            } catch (DateTimeParseException e2) {
                throw new IllegalArgumentException("expected epoch seconds or an ISO-8601 instant, got [" + s + "]");
            }
        }
    }
}
