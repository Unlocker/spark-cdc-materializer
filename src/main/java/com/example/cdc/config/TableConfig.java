package com.example.cdc.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.io.Serializable;

/**
 * Per-table materialization settings.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class TableConfig implements Serializable {

    /** Source schema (Debezium captures schema name from PostgreSQL). */
    private String schema = "public";

    /** Source table name. */
    private String table;

    /**
     * Primary key column(s) used for UPSERT logic.
     * Composite keys: comma-separated, e.g. {@code "tenant_id,order_id"}.
     */
    private String primaryKey = "";

    /**
     * Optional override for the sink target table name.
     * Defaults to the source table name when empty.
     */
    private String targetTable = "";

    /**
     * Optional override for the sink target schema.
     * Falls back to the global {@link JdbcConfig#getTargetSchema()} when empty.
     */
    private String targetSchema = "";

    /**
     * Whether to enable hard deletes for this table in the S3/Delta sink.
     * Overrides the global {@link S3Config#getDeleteStrategy()} if set.
     */
    private String deleteStrategy = "";

    // ── Getters / Setters ──────────────────────────────────────────────────────

    public String getSchema() { return schema; }
    public void setSchema(String schema) { this.schema = schema; }

    public String getTable() { return table; }
    public void setTable(String table) { this.table = table; }

    public String getPrimaryKey() { return primaryKey; }
    public void setPrimaryKey(String primaryKey) { this.primaryKey = primaryKey; }

    public String getTargetTable() { return targetTable; }
    public void setTargetTable(String targetTable) { this.targetTable = targetTable; }

    public String getTargetSchema() { return targetSchema; }
    public void setTargetSchema(String targetSchema) { this.targetSchema = targetSchema; }

    public String getDeleteStrategy() { return deleteStrategy; }
    public void setDeleteStrategy(String deleteStrategy) { this.deleteStrategy = deleteStrategy; }

    /**
     * Returns the fully qualified source name used as a lookup key.
     */
    public String sourceKey() {
        return schema + "." + table;
    }

    /**
     * Returns the primary key columns as a trimmed array.
     */
    public String[] primaryKeyColumns() {
        return java.util.Arrays.stream(primaryKey.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toArray(String[]::new);
    }

    /**
     * Resolved target table name (falls back to source table name).
     */
    public String resolvedTargetTable() {
        return (targetTable != null && !targetTable.isBlank()) ? targetTable : table;
    }
}
