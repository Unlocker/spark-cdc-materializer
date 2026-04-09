package com.example.cdc.processor;

import com.example.cdc.config.AppConfig;
import com.example.cdc.config.KafkaConfig;
import com.example.cdc.config.TableConfig;
import com.example.cdc.sink.CdcSink;
import com.example.cdc.sink.SinkFactory;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.stream.Collectors;

import static org.apache.spark.sql.functions.*;

/**
 * Builds and starts the Spark Structured Streaming pipeline.
 *
 * <h2>Flow</h2>
 * <pre>
 *  Kafka (Debezium JSON)
 *    │
 *    ├─ subscribePattern: {prefix}\.{schema}\.{table}  (one topic per table)
 *    │
 *    ▼
 *  parseDebeziumMessages()
 *    │  Extracts: topic, op, after_json, before_json,
 *    │            source_schema, source_table, ts_ms
 *    │  Supports both envelope formats:
 *    │    - schemas.enable=false  → flat payload
 *    │    - schemas.enable=true   → {"schema":{...},"payload":{...}}
 *    │
 *    ▼
 *  filterConfiguredTables()
 *    │  Drops events for tables not listed in config
 *    │
 *    ▼
 *  CdcSink.processBatch()   (foreachBatch)
 *    ├─ JdbcSink    → schema evolution + PostgreSQL upsert/delete
 *    └─ S3DeltaSink → Delta Lake MERGE with schema evolution
 * </pre>
 */
public class CdcStreamProcessor {

    private static final Logger log = LoggerFactory.getLogger(CdcStreamProcessor.class);

    private final SparkSession spark;
    private final AppConfig config;

    public CdcStreamProcessor(SparkSession spark, AppConfig config) {
        this.spark  = spark;
        this.config = config;
    }

    /**
     * Starts the streaming query and returns the {@link StreamingQuery} handle.
     * The caller is responsible for calling {@code spark.streams().awaitAnyTermination()}.
     */
    public StreamingQuery start() throws Exception {
        Dataset<Row> rawStream  = buildKafkaStream();
        Dataset<Row> cdcStream  = parseDebeziumMessages(rawStream);
        Dataset<Row> filtered   = filterConfiguredTables(cdcStream);

        CdcSink sink = SinkFactory.create(config, spark);

        String checkpointPath = config.getStreaming().getCheckpointLocation();
        String triggerInterval = config.getStreaming().getTriggerInterval();

        log.info("Starting CDC stream → sink={}, checkpoint={}, trigger={}",
                config.getSink().getType(), checkpointPath, triggerInterval);

        return filtered.writeStream()
                .option("checkpointLocation", checkpointPath)
                .trigger(Trigger.ProcessingTime(triggerInterval))
                .foreachBatch(sink::processBatch)
                .queryName("cdc-materializer")
                .start();
    }

    // ── Kafka source ──────────────────────────────────────────────────────────

    private Dataset<Row> buildKafkaStream() {
        KafkaConfig kafka = config.getKafka();

        // Build subscribe pattern matching all configured table topics:
        //   {prefix}.{schema1}.{table1}|{prefix}.{schema2}.{table2}|...
        String subscribePattern = buildTopicPattern(kafka.getTopicPrefix());
        log.info("Subscribing to Kafka pattern: {}", subscribePattern);

        var reader = spark.readStream()
                .format("kafka")
                .option("kafka.bootstrap.servers", kafka.getBootstrapServers())
                .option("subscribePattern", subscribePattern)
                .option("startingOffsets", kafka.getStartingOffsets())
                .option("kafka.group.id", kafka.getGroupId())
                .option("failOnDataLoss", "false");

        // Throttle to prevent overwhelming the driver during catch-up
        if (kafka.getMaxOffsetsPerTrigger() > 0) {
            reader = reader.option("maxOffsetsPerTrigger", kafka.getMaxOffsetsPerTrigger());
        }

        // Forward extra Kafka consumer options (SASL, SSL, etc.)
        for (var entry : kafka.getExtraOptions().entrySet()) {
            reader = reader.option("kafka." + entry.getKey(), entry.getValue());
        }

        return reader.load()
                .select(
                        col("topic"),
                        col("partition"),
                        col("offset"),
                        col("timestamp"),
                        col("value").cast("string").alias("raw_value")
                );
    }

    /**
     * Builds a regex subscribePattern that matches every configured table topic.
     * Pattern: {@code prefix\.(schema1\.table1|schema2\.table2|...)}
     */
    private String buildTopicPattern(String prefix) {
        List<TableConfig> tables = config.getTables();

        // If only one connector prefix is used, subscribe to ALL its topics
        // and filter in filterConfiguredTables(). This is simpler and works
        // when the list of tables is long.
        // Alternatively, build an exact OR pattern for strict topic selection.
        String tablePattern = tables.stream()
                .map(t -> escapeRegex(t.getSchema()) + "\\." + escapeRegex(t.getTable()))
                .collect(Collectors.joining("|"));

        return escapeRegex(prefix) + "\\.(" + tablePattern + ")";
    }

    private static String escapeRegex(String s) {
        return s.replace(".", "\\.").replace("-", "\\-");
    }

    // ── Debezium message parsing ───────────────────────────────────────────────

    /**
     * Parses the raw Kafka value (Debezium JSON) into structured columns.
     *
     * <p>Handles both serialization modes transparently via {@code coalesce}:
     * <ul>
     *   <li>Flat mode  ({@code schemas.enable=false}):
     *       {@code {"op":"c","after":{...},"source":{...},"ts_ms":...}}</li>
     *   <li>Envelope mode ({@code schemas.enable=true}):
     *       {@code {"schema":{...},"payload":{"op":"c","after":{...},...}}}</li>
     * </ul>
     *
     * <p>Output schema:
     * <pre>
     *   topic         STRING
     *   partition     INT
     *   offset        LONG
     *   kafka_ts      TIMESTAMP
     *   op            STRING    (c / u / d / r / t)
     *   after_json    STRING    (raw JSON of the after-image, NULL for deletes)
     *   before_json   STRING    (raw JSON of the before-image, NULL for inserts)
     *   source_schema STRING
     *   source_table  STRING
     *   ts_ms         LONG      (Debezium event timestamp)
     * </pre>
     */
    private Dataset<Row> parseDebeziumMessages(Dataset<Row> raw) {
        return raw.select(
                col("topic"),
                col("partition"),
                col("offset"),
                col("timestamp").alias("kafka_ts"),

                // op — operation code
                coalesce(
                        get_json_object(col("raw_value"), "$.payload.op"),
                        get_json_object(col("raw_value"), "$.op")
                ).alias("op"),

                // after — JSON string of the new row image
                coalesce(
                        get_json_object(col("raw_value"), "$.payload.after"),
                        get_json_object(col("raw_value"), "$.after")
                ).alias("after_json"),

                // before — JSON string of the old row image
                coalesce(
                        get_json_object(col("raw_value"), "$.payload.before"),
                        get_json_object(col("raw_value"), "$.before")
                ).alias("before_json"),

                // source metadata
                coalesce(
                        get_json_object(col("raw_value"), "$.payload.source.schema"),
                        get_json_object(col("raw_value"), "$.source.schema")
                ).alias("source_schema"),

                coalesce(
                        get_json_object(col("raw_value"), "$.payload.source.table"),
                        get_json_object(col("raw_value"), "$.source.table")
                ).alias("source_table"),

                // event timestamp
                coalesce(
                        get_json_object(col("raw_value"), "$.payload.ts_ms"),
                        get_json_object(col("raw_value"), "$.ts_ms")
                ).cast("long").alias("ts_ms")
        )
        // Drop rows where we couldn't extract op — likely Debezium schema-change
        // events or heartbeat messages on the __debezium-heartbeat topic.
        .filter(col("op").isNotNull().and(col("source_table").isNotNull()));
    }

    // ── Table filter ──────────────────────────────────────────────────────────

    /**
     * Keeps only rows that belong to tables explicitly listed in the config.
     */
    private Dataset<Row> filterConfiguredTables(Dataset<Row> parsed) {
        List<Row> allowed = config.getTables().stream()
                .map(t -> org.apache.spark.sql.RowFactory.create(t.getSchema(), t.getTable()))
                .collect(Collectors.toList());

        org.apache.spark.sql.types.StructType allowedSchema =
                new org.apache.spark.sql.types.StructType()
                        .add("_allowed_schema", org.apache.spark.sql.types.DataTypes.StringType)
                        .add("_allowed_table",  org.apache.spark.sql.types.DataTypes.StringType);

        Dataset<Row> allowedDf = spark.createDataFrame(allowed, allowedSchema);

        return parsed
                .join(allowedDf,
                        parsed.col("source_schema").equalTo(allowedDf.col("_allowed_schema"))
                            .and(parsed.col("source_table").equalTo(allowedDf.col("_allowed_table"))),
                        "inner")
                .drop("_allowed_schema", "_allowed_table");
    }
}
