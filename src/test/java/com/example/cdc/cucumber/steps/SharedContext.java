package com.example.cdc.cucumber.steps;

import com.example.cdc.config.*;
import com.example.cdc.sink.JdbcSink;
import com.example.cdc.sink.S3DeltaSink;
import com.example.cdc.support.SparkTestSupport;
import org.apache.spark.sql.SparkSession;
import org.testcontainers.containers.PostgreSQLContainer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.*;
import java.util.List;

/**
 * PicoContainer-managed shared state for one Cucumber scenario.
 *
 * <p>PicoContainer creates a new {@code SharedContext} at the start of each
 * scenario and disposes it (calling {@link #close()}) when the scenario ends.
 * All step classes receive the same instance via constructor injection.
 *
 * <h2>Infrastructure</h2>
 * <ul>
 *   <li>A single static {@link PostgreSQLContainer} is started once for the
 *       entire test suite (JVM lifetime) and reused across scenarios — avoids
 *       the ~3-second container startup cost per scenario.</li>
 *   <li>The Delta Lake sink uses a per-scenario temporary directory on the
 *       local filesystem (no MinIO/S3 required).</li>
 *   <li>The {@link SparkSession} is the shared singleton from
 *       {@link SparkTestSupport} (Delta Lake extensions pre-configured).</li>
 * </ul>
 */
public class SharedContext implements AutoCloseable {

    // ── Static infrastructure (started once) ─────────────────────────────────

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>("postgres:15-alpine")
                    .withDatabaseName("testdb")
                    .withUsername("test")
                    .withPassword("test");

    static {
        POSTGRES.start();
    }

    // ── Spark ─────────────────────────────────────────────────────────────────

    public final SparkSession spark = SparkTestSupport.spark();

    // ── Per-scenario state ────────────────────────────────────────────────────

    /** Target table used in the current scenario (set by step definitions). */
    public String targetSchema;
    public String targetTable;
    public String primaryKey  = "id";
    public String deleteStrategy = "SOFT";

    /** Temporary directory for Delta Lake tables (per scenario). */
    public Path deltaDir;

    /** Sinks — created lazily by step definitions. */
    public JdbcSink    jdbcSink;
    public S3DeltaSink deltaSink;

    /** Last processed batch ID — auto-incremented per processBatch() call. */
    private long batchCounter = 0L;

    // ── Initialisation ────────────────────────────────────────────────────────

    public SharedContext() {
        try {
            deltaDir = Files.createTempDirectory("cdc-delta-test-");
        } catch (Exception e) {
            throw new RuntimeException("Cannot create temp dir", e);
        }
    }

    // ── Factory helpers ───────────────────────────────────────────────────────

    /** Builds and caches a {@link JdbcSink} for {@link #targetSchema}.{@link #targetTable}. */
    public JdbcSink jdbcSink() {
        if (jdbcSink == null) {
            jdbcSink = new JdbcSink(buildJdbcConfig());
        }
        return jdbcSink;
    }

    /** Builds and caches a {@link S3DeltaSink} for {@link #targetSchema}.{@link #targetTable}. */
    public S3DeltaSink deltaSink() {
        if (deltaSink == null) {
            deltaSink = new S3DeltaSink(buildDeltaConfig());
        }
        return deltaSink;
    }

    /** Returns next batch ID (monotonically increasing). */
    public long nextBatchId() {
        return ++batchCounter;
    }

    // ── JDBC helpers ──────────────────────────────────────────────────────────

    public Connection openConnection() throws SQLException {
        return DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    // ── Config builders ───────────────────────────────────────────────────────

    private AppConfig buildJdbcConfig() {
        JdbcConfig jdbc = new JdbcConfig();
        jdbc.setUrl(POSTGRES.getJdbcUrl());
        jdbc.setUser(POSTGRES.getUsername());
        jdbc.setPassword(POSTGRES.getPassword());
        jdbc.setBatchSize(100);
        jdbc.setAddMetadataColumns(true);

        SinkConfig sinkCfg = new SinkConfig();
        sinkCfg.setType("jdbc");
        sinkCfg.setJdbc(jdbc);

        TableConfig tc = tableConf(targetSchema, targetTable, primaryKey);

        AppConfig cfg = new AppConfig();
        cfg.setTables(List.of(tc));
        cfg.setSink(sinkCfg);
        cfg.setStreaming(new StreamingConfig());
        return cfg;
    }

    private AppConfig buildDeltaConfig() {
        final Path dir = deltaDir; // effectively final for lambda

        S3Config localS3 = new S3Config() {
            @Override
            public String deltaTablePath(String s, String t) {
                return dir.resolve(s + "_" + t).toString();
            }
        };
        localS3.setDeleteStrategy(deleteStrategy);

        SinkConfig sinkCfg = new SinkConfig();
        sinkCfg.setType("s3");
        sinkCfg.setS3(localS3);

        TableConfig tc = tableConf(targetSchema, targetTable, primaryKey);

        AppConfig cfg = new AppConfig();
        cfg.setTables(List.of(tc));
        cfg.setSink(sinkCfg);
        cfg.setStreaming(new StreamingConfig());
        return cfg;
    }

    private static TableConfig tableConf(String schema, String table, String pk) {
        TableConfig tc = new TableConfig();
        tc.setSchema(schema);
        tc.setTable(table);
        tc.setPrimaryKey(pk);
        return tc;
    }

    /** Returns the local Delta path for {@link #targetSchema}.{@link #targetTable}. */
    public String deltaPath() {
        return deltaDir.resolve(targetSchema + "_" + targetTable).toString();
    }

    // ── Cleanup ───────────────────────────────────────────────────────────────

    @Override
    public void close() {
        // Temp directory is cleaned up by the OS; Spark and Postgres are static
        jdbcSink  = null;
        deltaSink = null;
    }
}
