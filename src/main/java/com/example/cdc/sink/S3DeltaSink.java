package com.example.cdc.sink;

import com.example.cdc.config.AppConfig;
import com.example.cdc.config.S3Config;
import com.example.cdc.config.TableConfig;
import io.delta.tables.DeltaTable;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.stream.Collectors;

import static org.apache.spark.sql.functions.*;

/**
 * CDC sink that materialises events as <strong>Delta Lake tables on S3</strong>.
 *
 * <h2>Path convention</h2>
 * Each source table is written to:
 * <pre>s3a://&lt;bucket&gt;/&lt;prefix&gt;/&lt;source_schema&gt;/&lt;source_table&gt;/</pre>
 *
 * <h2>Write strategy</h2>
 * <ul>
 *   <li><strong>UPSERT (c/u/r)</strong> — Delta MERGE with schema evolution
 *       ({@code withSchemaEvolution()}, Delta 3.x). New source columns are
 *       automatically added to the Delta table without manual DDL.</li>
 *   <li><strong>DELETE (d)</strong> — configurable per table or globally:
 *     <ul>
 *       <li>{@code SOFT} — adds {@code _cdc_deleted=true}; rows kept in history.</li>
 *       <li>{@code HARD} — physically removes rows via Delta MERGE + delete action.</li>
 *     </ul>
 *   </li>
 * </ul>
 *
 * <h2>Delta Lake 3.x merge API (correct chain)</h2>
 * <pre>
 *   DeltaTable.forPath(spark, path)
 *     .as("target")
 *     .merge(df.as("source"), condition)
 *     .whenMatched().updateAll()          // or .updateExpr(Map) / .delete()
 *     .whenNotMatched().insertAll()       // or .insertExpr(Map)
 *     .withSchemaEvolution()
 *     .execute();
 * </pre>
 *
 * <h2>Metadata columns always written</h2>
 * <pre>
 *   _cdc_op       STRING   — operation code (c/u/d/r)
 *   _cdc_ts_ms    LONG     — Debezium event timestamp
 *   _cdc_deleted  BOOLEAN  — true for soft-deleted rows (SOFT mode only)
 * </pre>
 */
public class S3DeltaSink implements CdcSink {

    private static final Logger log = LoggerFactory.getLogger(S3DeltaSink.class);

    public static final String COL_CDC_OP      = "_cdc_op";
    public static final String COL_CDC_TS      = "_cdc_ts_ms";
    public static final String COL_CDC_DELETED = "_cdc_deleted";

    private final AppConfig config;

    public S3DeltaSink(AppConfig config) {
        this.config = config;
    }

    // ── CdcSink ───────────────────────────────────────────────────────────────

    @Override
    public void processBatch(Dataset<Row> batchDf, long batchId) throws Exception {
        SparkSession spark = SparkSession.active();

        List<Row> tables = batchDf
                .select("source_schema", "source_table")
                .distinct()
                .collectAsList();

        if (tables.isEmpty()) {
            log.debug("Batch {} is empty, skipping.", batchId);
            return;
        }

        Dataset<Row> cachedBatch = batchDf.cache();
        try {
            for (Row tableRow : tables) {
                String srcSchema = tableRow.getString(0);
                String srcTable  = tableRow.getString(1);
                processTable(spark, cachedBatch, batchId, srcSchema, srcTable);
            }
        } finally {
            cachedBatch.unpersist();
        }
    }

    // ── Per-table processing ──────────────────────────────────────────────────

    private void processTable(
            SparkSession spark,
            Dataset<Row> cachedBatch,
            long batchId,
            String srcSchema,
            String srcTable) {

        Map<String, TableConfig> tableMap = config.tableConfigMap();
        TableConfig tc = tableMap.get(srcSchema + "." + srcTable);
        if (tc == null) {
            log.warn("No config for {}.{}, skipping.", srcSchema, srcTable);
            return;
        }

        S3Config s3 = config.getSink().getS3();
        String deltaPath = s3.deltaTablePath(srcSchema, tc.resolvedTargetTable());
        String[] pkCols  = tc.primaryKeyColumns();

        String deleteStrategy = tc.getDeleteStrategy().isBlank()
                ? s3.getDeleteStrategy() : tc.getDeleteStrategy();

        Dataset<Row> tableDf  = cachedBatch.filter(
                col("source_schema").equalTo(srcSchema)
                    .and(col("source_table").equalTo(srcTable)));

        Dataset<Row> upsertDf = tableDf.filter(col("op").isin("c", "u", "r"));
        Dataset<Row> deleteDf = tableDf.filter(col("op").equalTo("d"));

        long upsertCount = upsertDf.count();
        long deleteCount = deleteDf.count();
        log.info("Batch {}: {}.{} → upserts={}, deletes={}, path={}",
                batchId, srcSchema, srcTable, upsertCount, deleteCount, deltaPath);

        // ── Upserts ─────────────────────────────────────────────────────────
        if (upsertCount > 0) {
            Dataset<Row> upsertParsed = parseJsonToDf(spark, upsertDf, false);
            if (upsertParsed != null && !upsertParsed.isEmpty()) {

                if (!DeltaTable.isDeltaTable(spark, deltaPath)) {
                    log.info("Creating new Delta table at {}", deltaPath);
                    upsertParsed.write()
                            .format("delta")
                            .option("mergeSchema", "true")
                            .mode("overwrite")
                            .save(deltaPath);
                } else {
                    // FIX 1: правильная цепочка Delta 3.x
                    // .whenMatchedUpdateAll()   — неверно (нет такого метода)
                    // .whenNotMatchedInsertAll() — неверно
                    // Правильно: .whenMatched().updateAll()  и  .whenNotMatched().insertAll()
                    DeltaTable.forPath(spark, deltaPath)
                            .as("target")
                            .merge(upsertParsed.as("source"), mergeCondition(pkCols))
                            .whenMatched().updateAll()
                            .whenNotMatched().insertAll()
                            .withSchemaEvolution()
                            .execute();
                }
            }
        }

        // ── Deletes ─────────────────────────────────────────────────────────
        if (deleteCount > 0 && DeltaTable.isDeltaTable(spark, deltaPath)) {
            if ("HARD".equalsIgnoreCase(deleteStrategy)) {
                applyHardDeletes(spark, deleteDf, deltaPath, pkCols);
            } else {
                applySoftDeletes(spark, deleteDf, deltaPath, pkCols);
            }
        }
    }

    // ── Delete implementations ────────────────────────────────────────────────

    /**
     * Физически удаляет строки из Delta-таблицы через MERGE + delete action.
     */
    private void applyHardDeletes(
            SparkSession spark, Dataset<Row> deleteDf,
            String deltaPath, String[] pkCols) {

        Dataset<Row> keysDf = parseJsonToDf(spark, deleteDf, true);
        if (keysDf == null || keysDf.isEmpty()) return;

        // Оставляем только PK-колонки
        Dataset<Row> pkDf = keysDf.select(
                Arrays.stream(pkCols)
                      .map(pk -> col(pk))
                      .toArray(org.apache.spark.sql.Column[]::new)
        );

        // FIX 2: .whenMatchedDelete() — неверно
        // Правильно: .whenMatched().delete()
        DeltaTable.forPath(spark, deltaPath)
                .as("target")
                .merge(pkDf.as("source"), mergeCondition(pkCols))
                .whenMatched().delete()
                .execute();
    }

    /**
     * Помечает удалённые строки {@code _cdc_deleted=true} (soft delete).
     */
    private void applySoftDeletes(
            SparkSession spark, Dataset<Row> deleteDf,
            String deltaPath, String[] pkCols) {

        Dataset<Row> keysDf = parseJsonToDf(spark, deleteDf, true);
        if (keysDf == null || keysDf.isEmpty()) return;

        Dataset<Row> tombstones = keysDf
                .withColumn(COL_CDC_DELETED, lit(true));

        // Явная инициализация Map вместо double-brace + цикл внутри initializer
        Map<String, String> updateMap = new HashMap<>();
        updateMap.put(COL_CDC_DELETED, "true");
        updateMap.put(COL_CDC_TS,      "source." + COL_CDC_TS);
        updateMap.put(COL_CDC_OP,      "source." + COL_CDC_OP);

        Map<String, String> insertMap = new HashMap<>();
        insertMap.put(COL_CDC_DELETED, "true");
        insertMap.put(COL_CDC_TS,      "source." + COL_CDC_TS);
        insertMap.put(COL_CDC_OP,      "source." + COL_CDC_OP);
        for (String pk : pkCols) {
            insertMap.put(pk, "source." + pk);
        }

        // FIX 3: .whenMatchedUpdate(Map) и .whenNotMatchedInsert(Map) — неверно
        // Правильно: .whenMatched().updateExpr(Map)  и  .whenNotMatched().insertExpr(Map)
        DeltaTable.forPath(spark, deltaPath)
                .as("target")
                .merge(tombstones.as("source"), mergeCondition(pkCols))
                .whenMatched().updateExpr(updateMap)
                .whenNotMatched().insertExpr(insertMap)
                .withSchemaEvolution()
                .execute();
    }

    // ── JSON → DataFrame ──────────────────────────────────────────────────────

    /**
     * Парсит JSON-поле (after_json или before_json) в полноценный DataFrame.
     * CDC-метаданные ({@code _cdc_op}, {@code _cdc_ts_ms}) вставляются
     * непосредственно в JSON-строку, чтобы они попали в схему Delta-таблицы.
     *
     * <p><b>FIX 4</b>: {@code regexp_replace(Column, String, Column)} — такой
     * сигнатуры нет. Заменяем на {@code concat(..., substring(col, 2, MAX))},
     * где {@code substring} отбрасывает открывающий символ {@code '{'} и
     * {@code concat} вставляет метаданные в начало JSON-объекта.
     *
     * @param forDelete если {@code true} — читает {@code before_json}, иначе {@code after_json}
     */
    private Dataset<Row> parseJsonToDf(
            SparkSession spark, Dataset<Row> tableDf, boolean forDelete) {

        String jsonCol = forDelete ? "before_json" : "after_json";

        Dataset<String> jsonDs = tableDf
                .filter(col(jsonCol).isNotNull())
                .select(
                        // Вставляем метаданные как первые поля JSON-объекта.
                        // Было (не компилируется): regexp_replace(col(jsonCol), "^\\{", concat(...))
                        // Нет сигнатуры regexp_replace(Column, String, Column).
                        //
                        // Правильно: concat(prefix, substring(original, 2, MAX))
                        //   substring(..., 2, MAX) — пропускает открывающий символ '{'
                        //   prefix сам открывает новый JSON-объект '{'
                        concat(
                                lit("{\"" + COL_CDC_OP + "\":\""),
                                col("op"),
                                lit("\",\"" + COL_CDC_TS + "\":"),
                                coalesce(col("ts_ms"), lit(0L)).cast("string"),
                                lit(","),
                                // substring(str, pos, len): pos=2 пропускает '{', len=MAX
                                substring(col(jsonCol), 2, Integer.MAX_VALUE)
                        ).alias("json_with_meta")
                )
                .as(Encoders.STRING());

        if (jsonDs.isEmpty()) return null;

        return spark.read()
                .option("allowNonNumericNumbers", "true")
                .option("allowSingleQuotes",      "true")
                .json(jsonDs);
    }

    // ── Merge condition ───────────────────────────────────────────────────────

    /**
     * Строит условие JOIN для Delta MERGE по первичному ключу.
     * Пример для {@code ["id"]}: {@code "target.`id` = source.`id`"}
     */
    private String mergeCondition(String[] pkCols) {
        return Arrays.stream(pkCols)
                .map(pk -> "target." + quoteCol(pk) + " = source." + quoteCol(pk))
                .collect(Collectors.joining(" AND "));
    }

    private static String quoteCol(String col) {
        return "`" + col + "`";
    }
}
