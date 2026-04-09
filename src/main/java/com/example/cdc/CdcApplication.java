package com.example.cdc;

import com.example.cdc.config.AppConfig;
import com.example.cdc.config.S3Config;
import com.example.cdc.processor.CdcStreamProcessor;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Application entry point.
 *
 * <h2>Usage</h2>
 * <pre>
 * spark-submit \
 *   --class com.example.cdc.CdcApplication \
 *   --master k8s://https://&lt;k8s-api&gt; \
 *   spark-cdc-materializer-uber.jar \
 *   /app/config/application.yaml
 * </pre>
 *
 * <p>The single optional argument is the path to the YAML configuration file.
 * Defaults to {@code application.yaml} (resolved relative to the working directory).
 */
public class CdcApplication {

    private static final Logger log = LoggerFactory.getLogger(CdcApplication.class);

    public static void main(String[] args) throws Exception {

        String configPath = args.length > 0 ? args[0] : "application.yaml";
        log.info("Loading config from: {}", configPath);

        AppConfig config = AppConfig.fromFile(configPath);

        SparkSession spark = buildSparkSession(config);

        log.info("SparkSession created. App: {}, Version: {}",
                spark.sparkContext().appName(),
                spark.version());

        CdcStreamProcessor processor = new CdcStreamProcessor(spark, config);
        StreamingQuery query = processor.start();

        log.info("Streaming query started: id={}", query.id());

        // Block until query terminates (or throws)
        try {
            spark.streams().awaitAnyTermination();
        } catch (Exception e) {
            log.error("Streaming query terminated with error", e);
            throw e;
        } finally {
            spark.stop();
        }
    }

    // ── SparkSession builder ──────────────────────────────────────────────────

    private static SparkSession buildSparkSession(AppConfig config) {
        SparkSession.Builder builder = SparkSession.builder()
                .appName("cdc-materializer")
                // Delta Lake SQL extensions
                .config("spark.sql.extensions",
                        "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog",
                        "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                // Enable schema evolution for Delta MERGE
                .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
                // Structured Streaming settings
                .config("spark.sql.streaming.stateStore.providerClass",
                        "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider")
                .config("spark.sql.streaming.metricsEnabled", "true")
                // Serializer
                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                .config("spark.kryo.unsafe", "false");

        // S3 / Hadoop configuration
        if (config.getSink().isS3()) {
            S3Config s3 = config.getSink().getS3();

            if (!s3.getAccessKey().isBlank()) {
                builder.config("spark.hadoop.fs.s3a.access.key", s3.getAccessKey())
                       .config("spark.hadoop.fs.s3a.secret.key", s3.getSecretKey());
            }

            if (!s3.getEndpoint().isBlank()) {
                builder.config("spark.hadoop.fs.s3a.endpoint", s3.getEndpoint());
            }

            if (s3.isPathStyleAccess()) {
                builder.config("spark.hadoop.fs.s3a.path.style.access", "true");
            }

            builder.config("spark.hadoop.fs.s3a.impl",
                           "org.apache.hadoop.fs.s3a.S3AFileSystem")
                   .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                           s3.getAccessKey().isBlank()
                               // Use instance profile / IAM role when no explicit key
                               ? "com.amazonaws.auth.InstanceProfileCredentialsProvider"
                               : "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
                   // Large multi-part uploads for Parquet files
                   .config("spark.hadoop.fs.s3a.multipart.size",         "128M")
                   .config("spark.hadoop.fs.s3a.fast.upload",            "true")
                   .config("spark.hadoop.fs.s3a.fast.upload.buffer",     "disk")
                   // Connection pool
                   .config("spark.hadoop.fs.s3a.connection.maximum",     "200")
                   .config("spark.hadoop.fs.s3a.threads.max",            "32");
        }

        return builder.getOrCreate();
    }
}
