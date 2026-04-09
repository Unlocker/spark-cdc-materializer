package com.example.cdc.support;

import org.apache.spark.sql.SparkSession;

/**
 * Shared SparkSession for all tests.
 *
 * <p>Uses a static instance to avoid the overhead of re-creating a session
 * for each test class. The session is configured with:
 * <ul>
 *   <li>local[2] master (2 executor threads)</li>
 *   <li>Delta Lake SQL extensions</li>
 *   <li>Minimal shuffle partitions (4) for fast micro-batches in unit tests</li>
 *   <li>Delta schema auto-merge enabled</li>
 * </ul>
 *
 * <p><b>Usage:</b>
 * <pre>{@code
 * class MyTest {
 *     private final SparkSession spark = SparkTestSupport.spark();
 * }
 * }</pre>
 */
public final class SparkTestSupport {

    private static volatile SparkSession SESSION;

    private SparkTestSupport() {}

    /** Returns (lazily creating) the shared test SparkSession. */
    public static SparkSession spark() {
        if (SESSION == null) {
            synchronized (SparkTestSupport.class) {
                if (SESSION == null) {
                    SESSION = SparkSession.builder()
                            .master("local[2]")
                            .appName("cdc-test")
                            // Delta Lake extensions
                            .config("spark.sql.extensions",
                                    "io.delta.sql.DeltaSparkSessionExtension")
                            .config("spark.sql.catalog.spark_catalog",
                                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                            .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
                            // Keep partitions small for test speed
                            .config("spark.sql.shuffle.partitions", "4")
                            .config("spark.default.parallelism", "2")
                            // Disable noisy Spark UI in tests
                            .config("spark.ui.enabled", "false")
                            // In-memory metastore (no Hive dependency)
                            .config("spark.sql.warehouse.dir",
                                    System.getProperty("java.io.tmpdir") + "/spark-test-warehouse")
                            .getOrCreate();

                    SESSION.sparkContext().setLogLevel("WARN");
                }
            }
        }
        return SESSION;
    }

    /**
     * Configures the existing SparkSession for S3A access to a MinIO/LocalStack endpoint.
     * Safe to call multiple times (idempotent for the same endpoint).
     */
    public static void configureS3a(String endpoint, String accessKey, String secretKey) {
        SparkSession s = spark();
        s.conf().set("spark.hadoop.fs.s3a.endpoint",         endpoint);
        s.conf().set("spark.hadoop.fs.s3a.access.key",       accessKey);
        s.conf().set("spark.hadoop.fs.s3a.secret.key",       secretKey);
        s.conf().set("spark.hadoop.fs.s3a.path.style.access","true");
        s.conf().set("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem");
        s.conf().set("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
    }
}
