/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Locale;

/**
 * Which S3 endpoints the node may be pointed at. {@code endpoint} is a dataset setting: whoever may create a data
 * source or dataset otherwise chooses any URL the node can reach. Two cluster settings narrow that down:
 *
 * <ul>
 *   <li>{@link #ALLOWED_ENDPOINTS}: host patterns ({@link HostPattern}); empty allows any host.</li>
 *   <li>{@link #ALLOW_INSECURE_HTTP}: whether an {@code http://} endpoint is accepted at all.</li>
 * </ul>
 *
 * The policy is checked when a data source or dataset is validated and again whenever a store is opened, as the
 * settings may have changed in between. It is static: Elasticsearch creates this plugin once as a plugin (which is
 * handed the cluster settings) and once more as an extension of ES|QL (which is asked for the readers).
 */
record EndpointPolicy(List<HostPattern> allowed, boolean allowInsecureHttp) {

    static final String ALLOWED_ENDPOINTS_KEY = "esql.datasource.splunk.allowed_endpoints";
    static final String ALLOW_INSECURE_HTTP_KEY = "esql.datasource.splunk.allow_insecure_http";

    static final Setting<List<HostPattern>> ALLOWED_ENDPOINTS = Setting.listSetting(
        ALLOWED_ENDPOINTS_KEY,
        List.of(),
        HostPattern::parse,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );
    static final Setting<Boolean> ALLOW_INSECURE_HTTP = Setting.boolSetting(
        ALLOW_INSECURE_HTTP_KEY,
        false,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /** Until a node's settings are known: any host, https only (the settings' defaults). */
    private static volatile EndpointPolicy current = new EndpointPolicy(List.of(), false);

    EndpointPolicy {
        allowed = List.copyOf(allowed);
    }

    static EndpointPolicy current() {
        return current;
    }

    static void set(List<HostPattern> allowed, boolean allowInsecureHttp) {
        current = new EndpointPolicy(allowed, allowInsecureHttp);
    }

    /** Takes the node's settings and follows their updates. */
    static void watch(ClusterSettings settings) {
        set(settings.get(ALLOWED_ENDPOINTS), settings.get(ALLOW_INSECURE_HTTP));
        settings.addSettingsUpdateConsumer(ALLOWED_ENDPOINTS, ALLOW_INSECURE_HTTP, EndpointPolicy::set);
    }

    /**
     * The endpoint as a URI, when this policy allows it.
     *
     * @throws IllegalArgumentException with a message for the user when it is not a usable URL or not allowed
     */
    URI check(String endpoint) {
        URI uri;
        try {
            uri = new URI(endpoint);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("endpoint is not a valid URL: [" + endpoint + "]");
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        boolean http = scheme.equals("http");
        if (http == false && scheme.equals("https") == false) {
            throw new IllegalArgumentException("endpoint must be an https:// or http:// URL, got [" + endpoint + "]");
        }
        // java.net.URI has no host for an authority it can't parse as one, such as a name with an underscore
        String host = uri.getHost();
        if (host == null || host.isEmpty()) {
            throw new IllegalArgumentException("endpoint needs a host name or IP address, got [" + endpoint + "]");
        }
        if (http && allowInsecureHttp == false) {
            throw new IllegalArgumentException(
                "endpoint ["
                    + endpoint
                    + "] is plain http, which is refused unless the cluster setting ["
                    + ALLOW_INSECURE_HTTP_KEY
                    + "] is true; use an https:// endpoint"
            );
        }
        if (allowed.isEmpty() == false) {
            int port = uri.getPort() >= 0 ? uri.getPort() : http ? 80 : 443;
            boolean ok = false;
            for (HostPattern p : allowed) {
                ok |= p.matches(host, port);
            }
            if (ok == false) {
                throw new IllegalArgumentException(
                    "endpoint host [" + host + ":" + port + "] is not allowed by the cluster setting [" + ALLOWED_ENDPOINTS_KEY + "]"
                );
            }
        }
        return uri;
    }

    /**
     * One entry of {@link #ALLOWED_ENDPOINTS}: {@code host}, {@code *.suffix}, either with an optional {@code :port}.
     * A host is a DNS name or an IP address, an IPv6 address in brackets. Without a port, any port matches. A wildcard
     * matches every name below the suffix (any number of labels), not the suffix itself. Names compare without case
     * and without a trailing dot; nothing is resolved, so a name and its address are two different hosts.
     *
     * @param host   the lower-case host, or for a wildcard the suffix with its leading dot
     * @param port   the port, or -1 for any
     */
    record HostPattern(String host, boolean wildcard, int port) {

        static HostPattern parse(String pattern) {
            String s = pattern == null ? "" : pattern.trim().toLowerCase(Locale.ROOT);
            String host = s;
            String port = null;
            if (s.startsWith("[")) {
                int end = s.indexOf(']');
                if (end < 0 || (end + 1 < s.length() && s.charAt(end + 1) != ':')) {
                    throw invalid(pattern);
                }
                host = s.substring(0, end + 1);
                port = end + 1 < s.length() ? s.substring(end + 2) : null;
            } else if (s.indexOf(':') >= 0) {
                host = s.substring(0, s.indexOf(':'));
                port = s.substring(s.indexOf(':') + 1);
            }
            int portNumber = -1;
            if (port != null) {
                portNumber = port.length() <= 5 && BucketStore.isDigits(port) ? Integer.parseInt(port) : -1;
                if (portNumber < 1 || portNumber > 65535) {
                    throw invalid(pattern);
                }
            }
            boolean wildcard = host.startsWith("*.");
            host = normalize(wildcard ? host.substring(1) : host);
            if (host.isEmpty() || host.equals(".") || host.indexOf('*') >= 0 || host.indexOf('/') >= 0 || host.indexOf('@') >= 0) {
                throw invalid(pattern);
            }
            return new HostPattern(host, wildcard, portNumber);
        }

        private static IllegalArgumentException invalid(String pattern) {
            return new IllegalArgumentException(
                "["
                    + ALLOWED_ENDPOINTS_KEY
                    + "] takes hosts such as [s3.example.com], [*.amazonaws.com], [minio.internal:9000] or [[::1]:9000], got ["
                    + pattern
                    + "]"
            );
        }

        /** Lower case, without a trailing dot or an IPv6 address's brackets. */
        private static String normalize(String host) {
            String h = host.toLowerCase(Locale.ROOT);
            if (h.startsWith("[") && h.endsWith("]")) {
                h = h.substring(1, h.length() - 1);
            }
            return h.length() > 1 && h.endsWith(".") ? h.substring(0, h.length() - 1) : h;
        }

        boolean matches(String endpointHost, int endpointPort) {
            if (port >= 0 && port != endpointPort) {
                return false;
            }
            String h = normalize(endpointHost);
            return wildcard ? h.length() > host.length() && h.endsWith(host) : h.equals(host);
        }

        /** As it is written in the setting. */
        @Override
        public String toString() {
            String h = host.indexOf(':') >= 0 ? "[" + host + "]" : host;
            return (wildcard ? "*" : "") + h + (port >= 0 ? ":" + port : "");
        }
    }
}
