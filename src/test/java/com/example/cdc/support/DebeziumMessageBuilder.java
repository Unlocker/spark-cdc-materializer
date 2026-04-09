package com.example.cdc.support;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.sql.Timestamp;
import java.util.*;

/**
 * Test-data builder that produces a {@link Dataset<Row>} in the schema
 * emitted by {@code CdcStreamProcessor.parseDebeziumMessages()}.
 *
 * <p>This is the schema that both {@code JdbcSink} and {@code S3DeltaSink}
 * receive as their {@code batchDf} argument.
 *
 * <h2>Output schema</h2>
 * <pre>
 *   topic         STRING
 *   partition     INT
 *   offset        LONG
 *   kafka_ts      TIMESTAMP
 *   op            STRING      (c / u / d / r)
 *   after_json    STRING      (nullable — null for DELETE)
 *   before_json   STRING      (nullable — null for CREATE/READ)
 *   source_schema STRING
 *   source_table  STRING
 *   ts_ms         LONG
 * </pre>
 *
 * <h2>Usage</h2>
 * <pre>{@code
 * Dataset<Row> batch = DebeziumMessageBuilder.batch(spark)
 *     .insert("public", "users", Map.of("id", 1, "name", "Alice"))
 *     .insert("public", "users", Map.of("id", 2, "name", "Bob"))
 *     .update("public", "users",
 *             Map.of("id", 1, "name", "Alice-old"),
 *             Map.of("id", 1, "name", "Alice-new"))
 *     .delete("public", "users", Map.of("id", 2, "name", "Bob"))
 *     .build();
 * }</pre>
 */
public class DebeziumMessageBuilder {

    /** Parsed CDC event schema (matches CdcStreamProcessor output). */
    public static final StructType SCHEMA = new StructType()
            .add("topic",         DataTypes.StringType,    false)
            .add("partition",     DataTypes.IntegerType,   false)
            .add("offset",        DataTypes.LongType,      false)
            .add("kafka_ts",      DataTypes.TimestampType, true)
            .add("op",            DataTypes.StringType,    false)
            .add("after_json",    DataTypes.StringType,    true)
            .add("before_json",   DataTypes.StringType,    true)
            .add("source_schema", DataTypes.StringType,    false)
            .add("source_table",  DataTypes.StringType,    false)
            .add("ts_ms",         DataTypes.LongType,      true);

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final SparkSession spark;
    private final List<Row>    rows    = new ArrayList<>();
    private long               offsetCounter = 0L;

    private DebeziumMessageBuilder(SparkSession spark) {
        this.spark = spark;
    }

    /** Entry point. */
    public static DebeziumMessageBuilder batch(SparkSession spark) {
        return new DebeziumMessageBuilder(spark);
    }

    // ── Builder methods ───────────────────────────────────────────────────────

    /** Adds a CDC CREATE event. */
    public DebeziumMessageBuilder insert(String schema, String table, Map<String, Object> data) {
        return addRow("c", schema, table, null, data);
    }

    /** Adds a CDC UPDATE event. */
    public DebeziumMessageBuilder update(String schema, String table,
                                         Map<String, Object> before, Map<String, Object> after) {
        return addRow("u", schema, table, before, after);
    }

    /** Adds a CDC DELETE event (data goes to before_json). */
    public DebeziumMessageBuilder delete(String schema, String table, Map<String, Object> data) {
        return addRow("d", schema, table, data, null);
    }

    /** Adds a CDC snapshot READ event (treated as upsert). */
    public DebeziumMessageBuilder read(String schema, String table, Map<String, Object> data) {
        return addRow("r", schema, table, null, data);
    }

    // ── Build ─────────────────────────────────────────────────────────────────

    /** Creates the final {@link Dataset<Row>}. */
    public Dataset<Row> build() {
        return spark.createDataFrame(rows, SCHEMA);
    }

    // ── Internal ──────────────────────────────────────────────────────────────

    private DebeziumMessageBuilder addRow(String op, String schema, String table,
                                          Map<String, Object> before, Map<String, Object> after) {
        String topic      = "dbserver1." + schema + "." + table;
        long   offset     = offsetCounter++;
        long   tsMs       = System.currentTimeMillis();

        String afterJson  = toJson(after);
        String beforeJson = toJson(before);

        rows.add(RowFactory.create(
                topic, 0, offset,
                new Timestamp(tsMs),
                op, afterJson, beforeJson,
                schema, table, tsMs
        ));
        return this;
    }

    private static String toJson(Map<String, Object> map) {
        if (map == null) return null;
        try {
            return MAPPER.writeValueAsString(map);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize map to JSON", e);
        }
    }
}
