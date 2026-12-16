/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

/**
 * The errors a user has to see. Elasticsearch passes an {@link ExternalClientException} on with its message, where
 * other failures lose their cause. Build.gradle picks the compat source set by esVersion.
 */
final class CompatErrors {

    private CompatErrors() {}

    /** The bucket store refused or failed: {@code status} is S3's HTTP status (404 for a missing file), or 0. */
    static RuntimeException storage(StoragePath path, int status, String detail) {
        return new ExternalClientException("{}", detail);
    }

    /** A journal that doesn't decode. */
    static RuntimeException malformed(StoragePath path, String detail) {
        return new ExternalClientException("{}", detail);
    }

    /** A dataset set up in a way this plugin can't read. */
    static RuntimeException misconfigured(StoragePath path, String detail) {
        return new ExternalClientException("{}", detail);
    }
}
