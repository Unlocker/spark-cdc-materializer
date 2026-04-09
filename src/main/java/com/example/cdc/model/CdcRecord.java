package com.example.cdc.model;

import java.io.Serializable;
import java.util.Collections;
import java.util.Map;

/**
 * Parsed CDC record produced by a Debezium message.
 *
 * <p>The {@code afterData} / {@code beforeData} maps contain the actual
 * row values keyed by column name.  Values are the raw Java types produced
 * by Jackson's default JSON deserialization:
 * {@code String}, {@code Integer}, {@code Long}, {@code Double},
 * {@code Boolean}, {@code null}, nested {@code Map} or {@code List}.
 */
public class CdcRecord implements Serializable {

    private final String kafkaTopic;
    private final int kafkaPartition;
    private final long kafkaOffset;

    private final String sourceSchema;
    private final String sourceTable;

    private final Operation operation;

    /** Data row AFTER the change (null for DELETE). */
    private final Map<String, Object> afterData;

    /** Data row BEFORE the change (null for CREATE / READ). */
    private final Map<String, Object> beforeData;

    /** Debezium event timestamp in milliseconds. */
    private final long tsMs;

    public CdcRecord(
            String kafkaTopic,
            int kafkaPartition,
            long kafkaOffset,
            String sourceSchema,
            String sourceTable,
            Operation operation,
            Map<String, Object> afterData,
            Map<String, Object> beforeData,
            long tsMs) {
        this.kafkaTopic     = kafkaTopic;
        this.kafkaPartition = kafkaPartition;
        this.kafkaOffset    = kafkaOffset;
        this.sourceSchema   = sourceSchema;
        this.sourceTable    = sourceTable;
        this.operation      = operation;
        this.afterData      = afterData  != null ? afterData  : Collections.emptyMap();
        this.beforeData     = beforeData != null ? beforeData : Collections.emptyMap();
        this.tsMs           = tsMs;
    }

    // ── Convenience ───────────────────────────────────────────────────────────

    /** Fully-qualified source name: {@code schema.table}. */
    public String sourceKey() {
        return sourceSchema + "." + sourceTable;
    }

    /**
     * Returns the primary key value(s) from the data map.
     * Uses {@code afterData} for upserts, {@code beforeData} for deletes.
     */
    public Map<String, Object> dataMap() {
        return operation != null && operation.isDelete() ? beforeData : afterData;
    }

    // ── Getters ───────────────────────────────────────────────────────────────

    public String getKafkaTopic()    { return kafkaTopic; }
    public int getKafkaPartition()   { return kafkaPartition; }
    public long getKafkaOffset()     { return kafkaOffset; }
    public String getSourceSchema()  { return sourceSchema; }
    public String getSourceTable()   { return sourceTable; }
    public Operation getOperation()  { return operation; }
    public Map<String, Object> getAfterData()  { return afterData; }
    public Map<String, Object> getBeforeData() { return beforeData; }
    public long getTsMs()            { return tsMs; }

    @Override
    public String toString() {
        return "CdcRecord{" +
               "op=" + (operation != null ? operation.getCode() : "null") +
               ", source=" + sourceKey() +
               ", offset=" + kafkaOffset +
               '}';
    }
}
