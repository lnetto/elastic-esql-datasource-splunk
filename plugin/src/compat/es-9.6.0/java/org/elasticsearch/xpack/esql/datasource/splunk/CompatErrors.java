/*
 * Splunk bucket connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.splunk;

import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

/**
 * The errors a user has to see. Elasticsearch passes an {@link ExternalClientException} on with its message, where
 * other failures lose their cause; 9.6.0 builds that message from a condition, the path and a detail.
 * Build.gradle picks the compat source set by esVersion.
 */
final class CompatErrors {

    private CompatErrors() {}

    /** The bucket store refused or failed: {@code status} is S3's HTTP status (404 for a missing file), or 0. */
    static RuntimeException storage(StoragePath path, int status, String detail) {
        ExternalException.Condition condition = switch (status) {
            case 401, 403 -> ExternalException.Condition.ACCESS_DENIED;
            case 404 -> ExternalException.Condition.OBJECT_NOT_FOUND;
            default -> ExternalException.Condition.LISTING_FAILED;
        };
        return new ExternalClientException(condition, path, detail, "");
    }

    /** A journal that doesn't decode. */
    static RuntimeException malformed(StoragePath path, String detail) {
        return new ExternalClientException(ExternalException.Condition.MALFORMED_DATA, path, detail, "");
    }

    /** A dataset set up in a way this plugin can't read. */
    static RuntimeException misconfigured(StoragePath path, String detail) {
        return new ExternalClientException(ExternalException.Condition.OBJECT_NOT_FOUND, path, detail, "");
    }
}
