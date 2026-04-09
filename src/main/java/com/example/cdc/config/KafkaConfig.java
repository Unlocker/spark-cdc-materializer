package com.example.cdc.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

/**
 * Kafka / Debezium connection settings.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class KafkaConfig implements Serializable {

    /** Kafka bootstrap servers (comma-separated). */
    private String bootstrapServers = "localhost:9092";

    /**
     * Debezium topic prefix — matches the connector's `topic.prefix` property.
     * Topics are assumed to follow the pattern: {@code <prefix>.<schema>.<table>}.
     */
    private String topicPrefix = "dbserver1";

    /** Consumer group id for the Spark Kafka source. */
    private String groupId = "spark-cdc-materializer";

    /**
     * Starting offset strategy: {@code earliest}, {@code latest},
     * or a per-topic JSON offset map.
     */
    private String startingOffsets = "earliest";

    /**
     * Maximum number of offsets to consume per micro-batch trigger.
     * Set to 0 or negative to disable throttling.
     */
    private long maxOffsetsPerTrigger = 200_000L;

    /**
     * Whether Debezium messages include the schema envelope
     * ({@code value.converter.schemas.enable=true}).
     * When {@code true}, the payload is wrapped in {@code {"schema":{...},"payload":{...}}}.
     * When {@code false}, the payload IS the top-level object.
     */
    private boolean schemaEnvelopeEnabled = false;

    /** Extra Kafka consumer options forwarded as {@code kafka.*} Spark options. */
    private Map<String, String> extraOptions = new HashMap<>();

    // ── Getters / Setters ──────────────────────────────────────────────────────

    public String getBootstrapServers() { return bootstrapServers; }
    public void setBootstrapServers(String bootstrapServers) { this.bootstrapServers = bootstrapServers; }

    public String getTopicPrefix() { return topicPrefix; }
    public void setTopicPrefix(String topicPrefix) { this.topicPrefix = topicPrefix; }

    public String getGroupId() { return groupId; }
    public void setGroupId(String groupId) { this.groupId = groupId; }

    public String getStartingOffsets() { return startingOffsets; }
    public void setStartingOffsets(String startingOffsets) { this.startingOffsets = startingOffsets; }

    public long getMaxOffsetsPerTrigger() { return maxOffsetsPerTrigger; }
    public void setMaxOffsetsPerTrigger(long maxOffsetsPerTrigger) { this.maxOffsetsPerTrigger = maxOffsetsPerTrigger; }

    public boolean isSchemaEnvelopeEnabled() { return schemaEnvelopeEnabled; }
    public void setSchemaEnvelopeEnabled(boolean schemaEnvelopeEnabled) { this.schemaEnvelopeEnabled = schemaEnvelopeEnabled; }

    public Map<String, String> getExtraOptions() { return extraOptions; }
    public void setExtraOptions(Map<String, String> extraOptions) { this.extraOptions = extraOptions; }
}
