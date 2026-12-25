/*
 * Splunk bucket connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.splunk;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A path-style S3 endpoint on the loopback interface, enough for {@link S3BucketStore}: ListObjectsV2 and GetObject
 * over the objects put into it (keys are {@code <bucket>/<key>}), or whatever {@link #responder} answers instead.
 */
final class FakeS3 implements AutoCloseable {

    /** Answers a request itself and returns true, or returns false for the default behaviour. */
    @FunctionalInterface
    interface Responder {
        boolean respond(HttpExchange exchange) throws IOException;
    }

    final Map<String, byte[]> objects = new ConcurrentSkipListMap<>();
    final AtomicInteger requests = new AtomicInteger();
    volatile Responder responder;

    private final HttpServer server;
    private final ExecutorService executor = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "fake-s3");
        t.setDaemon(true);
        return t;
    });

    FakeS3() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", this::handle);
        server.setExecutor(executor);
        server.start();
    }

    String endpoint() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    FakeS3 put(String bucketAndKey, byte[] content) {
        objects.put(bucketAndKey, content);
        return this;
    }

    static void send(HttpExchange exchange, int status, String body) throws IOException {
        send(exchange, status, body.getBytes(StandardCharsets.UTF_8));
    }

    static void send(HttpExchange exchange, int status, byte[] body) throws IOException {
        exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    static String param(HttpExchange exchange, String name) {
        String query = exchange.getRequestURI().getRawQuery();
        if (query != null) {
            for (String pair : query.split("&")) {
                int eq = pair.indexOf('=');
                if (eq > 0 && pair.substring(0, eq).equals(name)) {
                    return URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                }
            }
        }
        return null;
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            requests.incrementAndGet();
            Responder r = responder;
            if (r != null && r.respond(exchange)) {
                return;
            }
            String path = exchange.getRequestURI().getPath().substring(1);
            if (param(exchange, "list-type") != null) {
                String bucket = path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
                String prefix = bucket + "/" + (param(exchange, "prefix") == null ? "" : param(exchange, "prefix"));
                StringBuilder xml = new StringBuilder("<ListBucketResult><IsTruncated>false</IsTruncated>");
                objects.forEach((key, content) -> {
                    if (key.startsWith(prefix) && (param(exchange, "delimiter") == null || key.indexOf('/', prefix.length()) < 0)) {
                        xml.append("<Contents><Key>").append(key.substring(bucket.length() + 1)).append("</Key><Size>");
                        xml.append(content.length).append("</Size><LastModified>2024-01-01T00:00:00Z</LastModified></Contents>");
                    }
                });
                send(exchange, 200, xml.append("</ListBucketResult>").toString());
                return;
            }
            byte[] content = objects.get(path);
            if (content == null) {
                send(exchange, 404, "<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>");
                return;
            }
            String range = exchange.getRequestHeaders().getFirst("Range");
            if (range != null) {
                int from = Integer.parseInt(range.substring("bytes=".length(), range.length() - 1));
                send(exchange, 206, java.util.Arrays.copyOfRange(content, from, content.length));
                return;
            }
            send(exchange, 200, content);
        }
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
