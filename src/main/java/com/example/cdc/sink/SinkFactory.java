package com.example.cdc.sink;

import com.example.cdc.config.AppConfig;
import org.apache.spark.sql.SparkSession;

/**
 * Creates the appropriate {@link CdcSink} based on the active sink type.
 */
public final class SinkFactory {

    private SinkFactory() {}

    public static CdcSink create(AppConfig config, SparkSession spark) {
        String type = config.getSink().getType();
        return switch (type.toLowerCase()) {
            case "jdbc" -> new JdbcSink(config);
            case "s3"   -> new S3DeltaSink(config);
            default     -> throw new IllegalArgumentException("Unknown sink type: " + type);
        };
    }
}
