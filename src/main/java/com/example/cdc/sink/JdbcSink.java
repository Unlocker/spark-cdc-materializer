package com.example.cdc.sink;

import com.example.cdc.config.AppConfig;
import com.example.cdc.config.JdbcConfig;
import com.example.cdc.config.TableConfig;
import com.example.cdc.model.Operation;
import com.example.cdc.schema.JdbcSchemaManager;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.*;
import java.util.stream.Collectors;

import static org.apache.spark.sql.functions.*;

/**
 * CDC sink that materialises events into a PostgreSQL database via JDBC.
 *
 * <h2>Write strategy</h2>
 * <ul>
 *   <li><strong>UPSERT (c/u/r)</strong> — {@code INSERT … ON CONFLICT (pk) DO UPDATE SET …}
 *       with a guard {@code WHERE target._cdc_ts_ms < excluded._cdc_ts_ms} to prevent
 *       stale events from overwriting newer data (idempotent re-processing).</li>
 *   <li><strong>DELETE (d)</strong> — {@code DELETE FROM … WHERE pk = ?}.</li>
 * </ul>
 *
 * <h2>Schema evolution</h2>
 * Handled by {@link JdbcSchemaManager} on the driver before the actual writes.
 * New columns detected in the incoming Debezium payload trigger
 * {@code ALTER TABLE … ADD COLUMN IF NOT EXISTS}.
 *
 * <h2>Parallelism</h2>
 * Data for each table is repartitioned to
 * {@code streaming.jdbcWritePartitions} and written in parallel using
 * {@code foreachPartition} (one JDBC connection per partition).
 */
public class JdbcSink implements CdcSink {

    private static final Logger log = LoggerFactory.getLogger(JdbcSink.class);

    private final AppConfig config;

    // Schema manager lives on the driver; NOT serialized to executors.
    // It is re-created on deserialization (transient).
    private transient JdbcSchemaManager schemaManager;
    private transient ObjectMapper       objectMapper;

    public JdbcSink(AppConfig config) {
        this.config = config;
    }

    // ── CdcSink ───────────────────────────────────────────────────────────────

    @Override
    public void processBatch(Dataset<Row> batchDf, long batchId) throws Exception {
        init();

        // Collect distinct (schema, table) pairs in this batch
        List<Row> tables = batchDf
                .select("source_schema", "source_table")
                .distinct()
                .collectAsList();

        if (tables.isEmpty()) {
            log.debug("Batch {} is empty, skipping.", batchId);
            return;
        }

        // Cache the batch so we can re-scan it per table without re-reading Kafka
        Dataset<Row> cachedBatch = batchDf.cache();

        try {
            for (Row tableRow : tables) {
                String srcSchema = tableRow.getString(0);
                String srcTable  = tableRow.getString(1);
                processTable(cachedBatch, batchId, srcSchema, srcTable);
            }
        } finally {
            cachedBatch.unpersist();
        }
    }

    // ── Per-table processing ──────────────────────────────────────────────────

    private void processTable(
            Dataset<Row> cachedBatch,
            long batchId,
            String srcSchema,
            String srcTable) throws Exception {

        Map<String, TableConfig> tableMap = config.tableConfigMap();
        TableConfig tc = tableMap.get(srcSchema + "." + srcTable);
        if (tc == null) {
            log.warn("No config found for {}.{}, skipping.", srcSchema, srcTable);
            return;
        }

        JdbcConfig jdbcCfg = config.getSink().getJdbc();
        String targetSchema = tc.getTargetSchema().isBlank()
                ? jdbcCfg.resolveSchema(srcSchema) : tc.getTargetSchema();
        String targetTable  = tc.resolvedTargetTable();
        String[] pkCols     = tc.primaryKeyColumns();

        // Filter this table's rows
        Dataset<Row> tableDf = cachedBatch.filter(
                col("source_schema").equalTo(srcSchema)
                    .and(col("source_table").equalTo(srcTable))
        );

        // Split into upserts and deletes
        Dataset<Row> upsertDf = tableDf.filter(col("op").isin("c", "u", "r"));
        Dataset<Row> deleteDf = tableDf.filter(col("op").equalTo("d"));

        long upsertCount = upsertDf.count();
        long deleteCount = deleteDf.count();
        log.info("Batch {}: {}.{} → upserts={}, deletes={}", batchId,
                targetSchema, targetTable, upsertCount, deleteCount);

        // ── Schema evolution (driver, single-threaded) ──────────────────────
        if (upsertCount > 0) {
            // Collect one sample row to infer incoming columns
            Row sample = upsertDf
                    .filter(col("after_json").isNotNull())
                    .select("after_json")
                    .limit(1)
                    .collectAsList()
                    .stream().findFirst().orElse(null);

            if (sample != null) {
                Map<String, Object> sampleData = parseJson(sample.getString(0));
                try (Connection conn = openConnection(jdbcCfg)) {
                    schemaManager.ensureSchema(conn, targetSchema, targetTable, pkCols, sampleData);
                }
            }
        }

        // ── Collect all column names present in this batch ──────────────────
        // We need the full set to build a stable column order for the INSERT.
        // Use spark.read.json schema inference on the after_json strings.
        List<String> dataColumns = inferColumnOrder(upsertDf, deleteDf);

        // ── Upserts ─────────────────────────────────────────────────────────
        if (upsertCount > 0) {
            final String tgtSchema  = targetSchema;
            final String tgtTable   = targetTable;
            final String[] finalPk  = pkCols;
            final List<String> cols = dataColumns;
            final JdbcConfig   jdbc = jdbcCfg;
            final boolean meta      = jdbcCfg.isAddMetadataColumns();

            int partitions = config.getStreaming().getJdbcWritePartitions();
            upsertDf.repartition(partitions)
                    .foreachPartition(rows -> {
                        ObjectMapper om = new ObjectMapper();
                        try (Connection conn = openConnectionStatic(jdbc)) {
                            conn.setAutoCommit(false);
                            String sql = buildUpsertSql(tgtSchema, tgtTable, finalPk, cols, meta);
                            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                                int count = 0;
                                while (rows.hasNext()) {
                                    Row row = rows.next();
                                    String afterJson = row.getAs("after_json");
                                    if (afterJson == null) continue;
                                    Map<String, Object> data = om.readValue(
                                            afterJson, new TypeReference<Map<String, Object>>(){});
                                    bindUpsertParams(ps, cols, data, row.<Long>getAs("ts_ms"),
                                            row.<String>getAs("op"), meta);
                                    ps.addBatch();
                                    if (++count % jdbc.getBatchSize() == 0) {
                                        ps.executeBatch();
                                    }
                                }
                                ps.executeBatch();
                                conn.commit();
                            } catch (Exception ex) {
                                conn.rollback();
                                throw new RuntimeException("JDBC upsert failed for " +
                                        tgtSchema + "." + tgtTable, ex);
                            }
                        }
                    });
        }

        // ── Deletes ─────────────────────────────────────────────────────────
        if (deleteCount > 0) {
            final String tgtSchema  = targetSchema;
            final String tgtTable   = targetTable;
            final String[] finalPk  = pkCols;
            final JdbcConfig jdbc   = jdbcCfg;

            deleteDf.repartition(config.getStreaming().getJdbcWritePartitions())
                    .foreachPartition(rows -> {
                        ObjectMapper om = new ObjectMapper();
                        try (Connection conn = openConnectionStatic(jdbc)) {
                            conn.setAutoCommit(false);
                            String sql = buildDeleteSql(tgtSchema, tgtTable, finalPk);
                            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                                int count = 0;
                                while (rows.hasNext()) {
                                    Row row = rows.next();
                                    // For deletes, the key is in before_json
                                    String beforeJson = row.getAs("before_json");
                                    if (beforeJson == null) continue;
                                    Map<String, Object> data = om.readValue(
                                            beforeJson, new TypeReference<Map<String, Object>>(){});
                                    bindDeleteParams(ps, finalPk, data);
                                    ps.addBatch();
                                    if (++count % jdbc.getBatchSize() == 0) {
                                        ps.executeBatch();
                                    }
                                }
                                ps.executeBatch();
                                conn.commit();
                            } catch (Exception ex) {
                                conn.rollback();
                                throw new RuntimeException("JDBC delete failed for " +
                                        tgtSchema + "." + tgtTable, ex);
                            }
                        }
                    });
        }
    }

    // ── SQL builders ──────────────────────────────────────────────────────────

    /**
     * Builds a PostgreSQL UPSERT statement:
     * <pre>
     * INSERT INTO "schema"."table" (col1, col2, ..., _cdc_op, _cdc_ts_ms)
     * VALUES (?, ?, ..., ?, ?)
     * ON CONFLICT (pk1, pk2)
     * DO UPDATE SET col1 = EXCLUDED.col1, ...
     * WHERE "schema"."table"._cdc_ts_ms < EXCLUDED._cdc_ts_ms
     * </pre>
     */
    private static String buildUpsertSql(
            String schema, String table, String[] pk, List<String> cols, boolean meta) {

        List<String> allCols = new ArrayList<>(cols);
        if (meta) {
            if (!allCols.contains(JdbcSchemaManager.META_OP)) allCols.add(JdbcSchemaManager.META_OP);
            if (!allCols.contains(JdbcSchemaManager.META_TS)) allCols.add(JdbcSchemaManager.META_TS);
        }

        String quotedTable = JdbcSchemaManager.quotedTable(schema, table);

        // Column list
        String colList = allCols.stream()
                .map(JdbcSchemaManager::quotedIdentifier)
                .collect(Collectors.joining(", "));

        // Placeholder list
        String placeholders = allCols.stream().map(c -> "?").collect(Collectors.joining(", "));

        // PK conflict target
        String pkList = Arrays.stream(pk)
                .map(JdbcSchemaManager::quotedIdentifier)
                .collect(Collectors.joining(", "));

        // SET clause — exclude primary key columns from the update
        Set<String> pkSet = Arrays.stream(pk)
                .map(String::toLowerCase)
                .collect(Collectors.toSet());
        String setClause = allCols.stream()
                .filter(c -> !pkSet.contains(c.toLowerCase()))
                .map(c -> JdbcSchemaManager.quotedIdentifier(c) +
                          " = EXCLUDED." + JdbcSchemaManager.quotedIdentifier(c))
                .collect(Collectors.joining(", "));

        StringBuilder sql = new StringBuilder();
        sql.append("INSERT INTO ").append(quotedTable)
           .append(" (").append(colList).append(")\n")
           .append("VALUES (").append(placeholders).append(")\n")
           .append("ON CONFLICT (").append(pkList).append(")\n")
           .append("DO UPDATE SET ").append(setClause);

        // Idempotency guard: only apply if event is newer than current row
        if (meta) {
            sql.append("\nWHERE ").append(quotedTable).append(".")
               .append(JdbcSchemaManager.quotedIdentifier(JdbcSchemaManager.META_TS))
               .append(" < EXCLUDED.")
               .append(JdbcSchemaManager.quotedIdentifier(JdbcSchemaManager.META_TS))
               .append(" OR ").append(quotedTable).append(".")
               .append(JdbcSchemaManager.quotedIdentifier(JdbcSchemaManager.META_TS))
               .append(" IS NULL");
        }
        return sql.toString();
    }

    private static String buildDeleteSql(String schema, String table, String[] pk) {
        String conditions = Arrays.stream(pk)
                .map(c -> JdbcSchemaManager.quotedIdentifier(c) + " = ?")
                .collect(Collectors.joining(" AND "));
        return "DELETE FROM " + JdbcSchemaManager.quotedTable(schema, table) +
               " WHERE " + conditions;
    }

    // ── Parameter binding ─────────────────────────────────────────────────────

    private static void bindUpsertParams(
            PreparedStatement ps,
            List<String> cols,
            Map<String, Object> data,
            Long tsMs,
            String opCode,
            boolean meta) throws SQLException {

        int idx = 1;
        for (String col : cols) {
            Object val = data.get(col);
            setParam(ps, idx++, val);
        }
        if (meta) {
            ps.setString(idx++, opCode);
            if (tsMs != null) ps.setLong(idx, tsMs); else ps.setNull(idx, Types.BIGINT);
        }
    }

    private static void bindDeleteParams(
            PreparedStatement ps, String[] pk, Map<String, Object> data) throws SQLException {
        int idx = 1;
        for (String col : pk) {
            setParam(ps, idx++, data.get(col));
        }
    }

    private static void setParam(PreparedStatement ps, int idx, Object value) throws SQLException {
        if (value == null) {
            ps.setNull(idx, Types.NULL);
        } else if (value instanceof String) {
            ps.setString(idx, (String) value);
        } else if (value instanceof Integer) {
            ps.setLong(idx, ((Integer) value).longValue());
        } else if (value instanceof Long) {
            ps.setLong(idx, (Long) value);
        } else if (value instanceof Double) {
            ps.setDouble(idx, (Double) value);
        } else if (value instanceof Float) {
            ps.setDouble(idx, ((Float) value).doubleValue());
        } else if (value instanceof Boolean) {
            ps.setBoolean(idx, (Boolean) value);
        } else {
            // Map / List → serialize to JSON string, target type is JSONB
            ps.setString(idx, value.toString());
        }
    }

    // ── Schema inference ──────────────────────────────────────────────────────

    /**
     * Infers a stable column order from all after_json strings in the batch.
     * Uses {@code SparkSession.active().read().json()} which reads all JSON
     * values and returns the merged schema.
     */
    private List<String> inferColumnOrder(Dataset<Row> upsertDf, Dataset<Row> deleteDf) {
        Dataset<String> afterJsons = upsertDf
                .filter(col("after_json").isNotNull())
                .select("after_json")
                .as(Encoders.STRING());

        if (afterJsons.isEmpty()) {
            // Fallback: derive from before_json (delete-only batch)
            afterJsons = deleteDf
                    .filter(col("before_json").isNotNull())
                    .select("before_json")
                    .as(Encoders.STRING());
        }

        if (afterJsons.isEmpty()) return Collections.emptyList();

        SparkSession spark = SparkSession.active();
        return Arrays.asList(spark.read().json(afterJsons).schema().fieldNames());
    }

    // ── JDBC connection ───────────────────────────────────────────────────────

    /** Driver-side connection (uses instance config). */
    private Connection openConnection(JdbcConfig cfg) throws SQLException {
        return openConnectionStatic(cfg);
    }

    /** Static helper usable inside foreachPartition lambdas. */
    static Connection openConnectionStatic(JdbcConfig cfg) throws SQLException {
        Properties props = new Properties();
        props.setProperty("user",     cfg.getUser());
        props.setProperty("password", cfg.getPassword());
        props.setProperty("loginTimeout", String.valueOf(cfg.getConnectionTimeoutSec()));
        return DriverManager.getConnection(cfg.getUrl(), props);
    }

    // ── Lazy init ─────────────────────────────────────────────────────────────

    private void init() {
        if (schemaManager == null) {
            schemaManager = new JdbcSchemaManager(config.getSink().getJdbc().isAddMetadataColumns());
        }
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
        }
    }

    private Map<String, Object> parseJson(String json) throws Exception {
        return objectMapper.readValue(json, new TypeReference<Map<String, Object>>(){});
    }
}
