package com.example.cdc.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.io.Serializable;

/**
 * Spark Structured Streaming tuning parameters.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class StreamingConfig implements Serializable {

    /**
     * Trigger interval passed to {@code Trigger.ProcessingTime(...)}.
     * Examples: {@code "30 seconds"}, {@code "1 minute"}, {@code "0"} (as fast as possible).
     */
    private String triggerInterval = "30 seconds";

    /**
     * Root path for streaming checkpoints.
     * For S3 sink use {@code s3a://bucket/checkpoints/cdc}.
     * For JDBC sink a local PVC path or S3 path works.
     */
    private String checkpointLocation = "/tmp/spark-cdc-checkpoints";

    /**
     * Number of Spark partitions used when repartitioning each micro-batch
     * before writing to JDBC.  Set roughly 2× the number of executor cores.
     */
    private int jdbcWritePartitions = 10;

    // ── Getters / Setters ──────────────────────────────────────────────────────

    public String getTriggerInterval() { return triggerInterval; }
    public void setTriggerInterval(String triggerInterval) { this.triggerInterval = triggerInterval; }

    public String getCheckpointLocation() { return checkpointLocation; }
    public void setCheckpointLocation(String checkpointLocation) { this.checkpointLocation = checkpointLocation; }

    public int getJdbcWritePartitions() { return jdbcWritePartitions; }
    public void setJdbcWritePartitions(int jdbcWritePartitions) { this.jdbcWritePartitions = jdbcWritePartitions; }
}
