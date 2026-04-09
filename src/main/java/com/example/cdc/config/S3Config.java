package com.example.cdc.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.io.Serializable;

/**
 * S3 / Delta Lake sink configuration.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class S3Config implements Serializable {

    /** S3 bucket name (without {@code s3a://} prefix). */
    private String bucket = "my-bucket";

    /**
     * Path prefix inside the bucket.
     * Each table will be written to {@code s3a://<bucket>/<prefix>/<schema>/<table>/}.
     */
    private String prefix = "cdc-data";

    /** AWS Access Key (or leave empty to use IAM role / env-vars). */
    private String accessKey = "";

    /** AWS Secret Key. */
    private String secretKey = "";

    /** S3-compatible endpoint URL (leave empty for AWS S3). */
    private String endpoint = "";

    /** Whether to use path-style access (required for MinIO and many S3-compatible stores). */
    private boolean pathStyleAccess = false;

    /**
     * Delete strategy for the Delta sink.
     * <ul>
     *   <li>{@code SOFT} — marks rows with {@code _cdc_deleted = true}, keeps history.</li>
     *   <li>{@code HARD} — physically removes rows from the Delta table.</li>
     * </ul>
     */
    private String deleteStrategy = "SOFT";

    /**
     * Whether to run {@code OPTIMIZE} (compaction) after each micro-batch write.
     * Disabled by default — run as a separate scheduled job in production.
     */
    private boolean optimizeAfterWrite = false;

    // ── Getters / Setters ──────────────────────────────────────────────────────

    public String getBucket() { return bucket; }
    public void setBucket(String bucket) { this.bucket = bucket; }

    public String getPrefix() { return prefix; }
    public void setPrefix(String prefix) { this.prefix = prefix; }

    public String getAccessKey() { return accessKey; }
    public void setAccessKey(String accessKey) { this.accessKey = accessKey; }

    public String getSecretKey() { return secretKey; }
    public void setSecretKey(String secretKey) { this.secretKey = secretKey; }

    public String getEndpoint() { return endpoint; }
    public void setEndpoint(String endpoint) { this.endpoint = endpoint; }

    public boolean isPathStyleAccess() { return pathStyleAccess; }
    public void setPathStyleAccess(boolean pathStyleAccess) { this.pathStyleAccess = pathStyleAccess; }

    public String getDeleteStrategy() { return deleteStrategy; }
    public void setDeleteStrategy(String deleteStrategy) { this.deleteStrategy = deleteStrategy; }

    public boolean isOptimizeAfterWrite() { return optimizeAfterWrite; }
    public void setOptimizeAfterWrite(boolean optimizeAfterWrite) { this.optimizeAfterWrite = optimizeAfterWrite; }

    /**
     * Returns the S3A base path for a given source schema and table.
     * Example: {@code s3a://my-bucket/cdc-data/public/users}
     */
    public String deltaTablePath(String schema, String table) {
        String base = "s3a://" + bucket + "/" + prefix;
        return base + "/" + schema + "/" + table;
    }
}
