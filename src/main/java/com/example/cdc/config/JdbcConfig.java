package com.example.cdc.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.io.Serializable;

/**
 * JDBC sink configuration (PostgreSQL target).
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class JdbcConfig implements Serializable {

    /** Full JDBC URL, e.g. {@code jdbc:postgresql://host:5432/dbname}. */
    private String url = "jdbc:postgresql://localhost:5432/target";

    /** DB user. */
    private String user = "postgres";

    /** DB password (prefer injecting via env-var reference). */
    private String password = "";

    /**
     * Target schema in the destination database.
     * Defaults to the same schema as the source.
     * Set to a non-empty value to override all tables to a single schema.
     */
    private String targetSchema = "";

    /** JDBC write batch size (rows per {@code executeBatch()} call). */
    private int batchSize = 1000;

    /**
     * JDBC connection pool size per Spark executor.
     * Each executor partition allocates its own connection;
     * this is the pool size per executor JVM.
     */
    private int connectionPoolSize = 4;

    /**
     * Connection timeout in seconds.
     */
    private int connectionTimeoutSec = 30;

    /**
     * Whether to add CDC metadata columns ({@code _cdc_op}, {@code _cdc_ts_ms})
     * to every target table.  Useful for debugging/auditing.
     */
    private boolean addMetadataColumns = true;

    // ── Getters / Setters ──────────────────────────────────────────────────────

    public String getUrl() { return url; }
    public void setUrl(String url) { this.url = url; }

    public String getUser() { return user; }
    public void setUser(String user) { this.user = user; }

    public String getPassword() { return password; }
    public void setPassword(String password) { this.password = password; }

    public String getTargetSchema() { return targetSchema; }
    public void setTargetSchema(String targetSchema) { this.targetSchema = targetSchema; }

    public int getBatchSize() { return batchSize; }
    public void setBatchSize(int batchSize) { this.batchSize = batchSize; }

    public int getConnectionPoolSize() { return connectionPoolSize; }
    public void setConnectionPoolSize(int connectionPoolSize) { this.connectionPoolSize = connectionPoolSize; }

    public int getConnectionTimeoutSec() { return connectionTimeoutSec; }
    public void setConnectionTimeoutSec(int connectionTimeoutSec) { this.connectionTimeoutSec = connectionTimeoutSec; }

    public boolean isAddMetadataColumns() { return addMetadataColumns; }
    public void setAddMetadataColumns(boolean addMetadataColumns) { this.addMetadataColumns = addMetadataColumns; }

    /**
     * Returns the resolved target schema for a given source schema.
     * If {@code targetSchema} is set, it is used for all tables;
     * otherwise the source schema is preserved.
     */
    public String resolveSchema(String sourceSchema) {
        return (targetSchema != null && !targetSchema.isBlank()) ? targetSchema : sourceSchema;
    }
}
