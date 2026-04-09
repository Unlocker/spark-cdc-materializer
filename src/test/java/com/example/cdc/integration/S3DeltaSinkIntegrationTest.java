package com.example.cdc.integration;

import com.example.cdc.config.*;
import com.example.cdc.sink.S3DeltaSink;
import com.example.cdc.support.DebeziumMessageBuilder;
import com.example.cdc.support.SparkTestSupport;
import io.delta.tables.DeltaTable;
import io.qameta.allure.*;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.*;

import static org.apache.spark.sql.functions.*;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Интеграционные тесты S3DeltaSink на локальной файловой системе.
 *
 * <p>Вместо реального S3 используется временная директория ({@link TempDir}).
 * S3Config переопределяется через анонимный подкласс, чтобы {@code deltaTablePath()}
 * возвращал локальный путь. Это позволяет тестировать всю логику Delta MERGE
 * и schema evolution без S3-инфраструктуры.
 */
@Epic("S3 / Delta Lake Sink")
@Feature("Delta Lake Integration")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@DisplayName("S3DeltaSink: интеграционные тесты с локальным Delta Lake")
class S3DeltaSinkIntegrationTest {

    @TempDir
    static Path tempDir;

    private static SparkSession spark;

    @BeforeAll
    static void initSpark() {
        spark = SparkTestSupport.spark();
    }

    // ── Создание таблицы при первом batch ─────────────────────────────────────

    @Test
    @Order(1)
    @Story("Создание Delta таблицы")
    @Description("Первый batch создаёт Delta-таблицу и записывает строки")
    @DisplayName("processBatch() создаёт Delta таблицу при первой записи")
    void processBatch_createsNewDeltaTable() throws Exception {
        S3DeltaSink sink = buildSink("public", "products");

        Dataset<Row> batch = DebeziumMessageBuilder.batch(spark)
                .insert("public", "products", row("sku", "P001", "name", "Widget", "price", 9.99))
                .insert("public", "products", row("sku", "P002", "name", "Gadget", "price", 19.99))
                .build();

        Allure.step("Первый batch — 2 INSERT", () ->
                sink.processBatch(batch, 1L));

        String path = deltaPath("public", "products");

        Allure.step("Проверяем что Delta таблица существует", () ->
                assertThat(DeltaTable.isDeltaTable(spark, path)).isTrue());

        Allure.step("Проверяем количество строк = 2", () -> {
            long count = spark.read().format("delta").load(path).count();
            assertThat(count).isEqualTo(2L);
        });
    }

    // ── MERGE / upsert ────────────────────────────────────────────────────────

    @Test
    @Order(2)
    @Story("MERGE / Upsert")
    @Description("UPDATE события обновляют строки через Delta MERGE; INSERT добавляют новые")
    @DisplayName("processBatch() выполняет MERGE при UPDATE событии")
    void processBatch_mergesUpdatedRows() throws Exception {
        S3DeltaSink sink = buildSink("public", "orders");

        // Первый batch — создаём строки
        sink.processBatch(DebeziumMessageBuilder.batch(spark)
                .insert("public", "orders", row("id", 1, "status", "NEW"))
                .insert("public", "orders", row("id", 2, "status", "NEW"))
                .build(), 1L);

        // Второй batch — обновляем id=1 и добавляем id=3
        Dataset<Row> updateBatch = DebeziumMessageBuilder.batch(spark)
                .update("public", "orders",
                        row("id", 1, "status", "NEW"),
                        row("id", 1, "status", "SHIPPED"))
                .insert("public", "orders", row("id", 3, "status", "NEW"))
                .build();

        Allure.step("Обрабатываем batch с UPDATE + INSERT", () ->
                sink.processBatch(updateBatch, 2L));

        String path = deltaPath("public", "orders");

        Allure.step("Проверяем что всего 3 строки", () -> {
            long count = spark.read().format("delta").load(path).count();
            assertThat(count).isEqualTo(3L);
        });

        Allure.step("Проверяем что id=1 обновлён до SHIPPED", () -> {
            Row updated = spark.read().format("delta").load(path)
                    .filter(col("id").equalTo(1))
                    .select("status")
                    .first();
            assertThat(updated.getString(0)).isEqualTo("SHIPPED");
        });

        Allure.step("Проверяем что id=2 остался NEW", () -> {
            Row unchanged = spark.read().format("delta").load(path)
                    .filter(col("id").equalTo(2))
                    .select("status")
                    .first();
            assertThat(unchanged.getString(0)).isEqualTo("NEW");
        });
    }

    // ── Schema evolution ──────────────────────────────────────────────────────

    @Test
    @Order(3)
    @Story("Schema evolution")
    @Description("""
            Новые колонки в CDC payload автоматически добавляются в Delta-таблицу
            через withSchemaEvolution() без ручного DDL.
            """)
    @DisplayName("processBatch() добавляет новую колонку через Delta schema evolution")
    void processBatch_addsNewColumnViaSchemaEvolution() throws Exception {
        S3DeltaSink sink = buildSink("public", "customers");

        // Первый batch — без email
        sink.processBatch(DebeziumMessageBuilder.batch(spark)
                .insert("public", "customers", row("id", 1, "name", "Alice"))
                .build(), 1L);

        // Второй batch — появилась колонка email
        Dataset<Row> batchWithEmail = DebeziumMessageBuilder.batch(spark)
                .insert("public", "customers", row("id", 2, "name", "Bob", "email", "bob@x.com"))
                .build();

        Allure.step("Обрабатываем batch с новой колонкой email", () ->
                sink.processBatch(batchWithEmail, 2L));

        String path = deltaPath("public", "customers");

        Allure.step("Проверяем что колонка email добавлена в схему", () -> {
            List<String> fields = Arrays.asList(
                    spark.read().format("delta").load(path).schema().fieldNames());
            assertThat(fields).contains("email");
        });

        Allure.step("Проверяем значение email для id=2", () -> {
            Row row = spark.read().format("delta").load(path)
                    .filter(col("id").equalTo(2))
                    .select("email")
                    .first();
            assertThat(row.getString(0)).isEqualTo("bob@x.com");
        });
    }

    // ── Soft delete ───────────────────────────────────────────────────────────

    @Test
    @Order(4)
    @Story("Soft delete")
    @Description("DELETE события помечают строку _cdc_deleted=true (SOFT стратегия)")
    @DisplayName("processBatch() помечает удалённые строки при SOFT delete")
    void processBatch_marksSoftDelete() throws Exception {
        S3DeltaSink sink = buildSink("soft", "items", "SOFT");

        sink.processBatch(DebeziumMessageBuilder.batch(spark)
                .insert("soft", "items", row("id", 1, "name", "Item-A"))
                .insert("soft", "items", row("id", 2, "name", "Item-B"))
                .build(), 1L);

        Dataset<Row> deleteBatch = DebeziumMessageBuilder.batch(spark)
                .delete("soft", "items", row("id", 1, "name", "Item-A"))
                .build();

        Allure.step("Выполняем SOFT DELETE для id=1", () ->
                sink.processBatch(deleteBatch, 2L));

        String path = deltaPath("soft", "items");

        Allure.step("Строка id=1 должна иметь _cdc_deleted=true", () -> {
            Row deleted = spark.read().format("delta").load(path)
                    .filter(col("id").equalTo(1))
                    .select(S3DeltaSink.COL_CDC_DELETED)
                    .first();
            assertThat(deleted.getBoolean(0)).isTrue();
        });

        Allure.step("Строка id=2 не должна быть помечена как удалённая", () -> {
            Row alive = spark.read().format("delta").load(path)
                    .filter(col("id").equalTo(2))
                    .select(S3DeltaSink.COL_CDC_DELETED)
                    .first();
            // _cdc_deleted может быть null для строк без удаления
            assertThat(alive.isNullAt(0) || !alive.getBoolean(0)).isTrue();
        });
    }

    // ── Hard delete ───────────────────────────────────────────────────────────

    @Test
    @Order(5)
    @Story("Hard delete")
    @Description("DELETE события с HARD стратегией физически удаляют строки из Delta")
    @DisplayName("processBatch() физически удаляет строки при HARD delete")
    void processBatch_hardDeleteRemovesRow() throws Exception {
        S3DeltaSink sink = buildSink("hard", "events", "HARD");

        sink.processBatch(DebeziumMessageBuilder.batch(spark)
                .insert("hard", "events", row("id", 1, "type", "CLICK"))
                .insert("hard", "events", row("id", 2, "type", "VIEW"))
                .build(), 1L);

        Dataset<Row> deleteBatch = DebeziumMessageBuilder.batch(spark)
                .delete("hard", "events", row("id", 1, "type", "CLICK"))
                .build();

        Allure.step("Выполняем HARD DELETE для id=1", () ->
                sink.processBatch(deleteBatch, 2L));

        String path = deltaPath("hard", "events");

        Allure.step("Должна остаться только 1 строка (id=2)", () -> {
            long count = spark.read().format("delta").load(path).count();
            assertThat(count).isEqualTo(1L);
        });

        Allure.step("id=1 физически отсутствует в таблице", () -> {
            long count = spark.read().format("delta").load(path)
                    .filter(col("id").equalTo(1)).count();
            assertThat(count).isZero();
        });
    }

    // ── CDC metadata columns ──────────────────────────────────────────────────

    @Test
    @Order(6)
    @Story("CDC metadata")
    @DisplayName("processBatch() записывает _cdc_op и _cdc_ts_ms в каждую строку")
    void processBatch_writesCdcMetadataColumns() throws Exception {
        S3DeltaSink sink = buildSink("meta", "log_table");

        Dataset<Row> batch = DebeziumMessageBuilder.batch(spark)
                .insert("meta", "log_table", row("id", 1, "data", "hello"))
                .build();

        sink.processBatch(batch, 1L);

        String path = deltaPath("meta", "log_table");

        Allure.step("Проверяем метаданные _cdc_op и _cdc_ts_ms", () -> {
            Row row = spark.read().format("delta").load(path)
                    .select(S3DeltaSink.COL_CDC_OP, S3DeltaSink.COL_CDC_TS)
                    .first();
            assertThat(row.getString(0)).isEqualTo("c");
            assertThat(row.getLong(1)).isGreaterThan(0L);
        });
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    @Step("Создаём S3DeltaSink для {schema}.{table}")
    private S3DeltaSink buildSink(String schema, String table) {
        return buildSink(schema, table, "SOFT");
    }

    @Step("Создаём S3DeltaSink для {schema}.{table} (deleteStrategy={deleteStrategy})")
    private S3DeltaSink buildSink(String schema, String table, String deleteStrategy) {
        // Переопределяем deltaTablePath() для использования локальной FS
        S3Config localS3 = new S3Config() {
            @Override
            public String deltaTablePath(String s, String t) {
                return tempDir.resolve(s + "_" + t).toString();
            }
        };
        localS3.setDeleteStrategy(deleteStrategy);

        SinkConfig sinkCfg = new SinkConfig();
        sinkCfg.setType("s3");
        sinkCfg.setS3(localS3);

        TableConfig tc = new TableConfig();
        tc.setSchema(schema);
        tc.setTable(table);
        tc.setPrimaryKey("id");

        AppConfig cfg = new AppConfig();
        cfg.setTables(List.of(tc));
        cfg.setSink(sinkCfg);
        cfg.setStreaming(new StreamingConfig());

        return new S3DeltaSink(cfg);
    }

    private String deltaPath(String schema, String table) {
        return tempDir.resolve(schema + "_" + table).toString();
    }

    @SuppressWarnings("unchecked")
    private static <K, V> Map<K, V> row(Object... kv) {
        Map<Object, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) map.put(kv[i], kv[i + 1]);
        return (Map<K, V>) map;
    }
}
