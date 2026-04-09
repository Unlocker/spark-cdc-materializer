package com.example.cdc.cucumber.steps;

import com.example.cdc.sink.S3DeltaSink;
import com.example.cdc.support.DebeziumMessageBuilder;
import io.cucumber.java.en.*;
import io.delta.tables.DeltaTable;
import io.qameta.allure.Allure;
import io.qameta.allure.Step;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import java.util.*;

import static org.apache.spark.sql.functions.col;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Cucumber step definitions for the {@code s3_delta_sink.feature} scenarios.
 *
 * <p>Uses PicoContainer: {@link SharedContext} is injected via the constructor.
 * Delta tables are created in a per-scenario temporary directory on the local
 * filesystem — no S3 infrastructure required.
 */
public class S3DeltaSinkSteps {

    private final SharedContext ctx;

    /** PicoContainer constructor injection. */
    public S3DeltaSinkSteps(SharedContext ctx) {
        this.ctx = ctx;
    }

    // ── Given ─────────────────────────────────────────────────────────────────

    @Given("целевая Delta таблица {string}.{string} с первичным ключом {string}")
    public void givenDeltaTarget(String schema, String table, String pk) {
        ctx.targetSchema  = schema;
        ctx.targetTable   = table;
        ctx.primaryKey    = pk;
        ctx.deleteStrategy = "SOFT";
    }

    @Given("целевая Delta таблица {string}.{string} со стратегией удаления {string}")
    public void givenDeltaTargetWithDeleteStrategy(String schema, String table, String strategy) {
        ctx.targetSchema   = schema;
        ctx.targetTable    = table;
        ctx.primaryKey     = "id";
        ctx.deleteStrategy = strategy;
    }

    // ── When ──────────────────────────────────────────────────────────────────

    @When("в Delta sink поступает INSERT с полями sku={string}, name={string}, price={double}")
    @Step("Delta sink: INSERT sku={0}, name={1}, price={2}")
    public void whenInsertProduct(String sku, String name, double price) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .insert(ctx.targetSchema, ctx.targetTable,
                        row("sku", sku, "name", name, "price", price))
                .build();
        Allure.step("processBatch INSERT sku=" + sku, () ->
                ctx.deltaSink().processBatch(batch, ctx.nextBatchId()));
    }

    @When("в Delta sink поступает INSERT с id={int} и status={string}")
    @Step("Delta sink: INSERT id={0}, status={1}")
    public void whenInsertWithStatus(int id, String status) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .insert(ctx.targetSchema, ctx.targetTable,
                        row("id", id, "status", status))
                .build();
        Allure.step("processBatch INSERT id=" + id, () ->
                ctx.deltaSink().processBatch(batch, ctx.nextBatchId()));
    }

    @When("в Delta sink поступает UPDATE: id={int}, status меняется с {string} на {string}")
    @Step("Delta sink: UPDATE id={0}: {1} → {2}")
    public void whenUpdateStatus(int id, String oldStatus, String newStatus) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .update(ctx.targetSchema, ctx.targetTable,
                        row("id", id, "status", oldStatus),
                        row("id", id, "status", newStatus))
                .build();
        Allure.step("processBatch UPDATE id=" + id, () ->
                ctx.deltaSink().processBatch(batch, ctx.nextBatchId()));
    }

    @When("в Delta sink поступает INSERT с id={int} и name={string} без колонки email")
    @Step("Delta sink: INSERT id={0}, name={1} (без email)")
    public void whenInsertWithoutEmail(int id, String name) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .insert(ctx.targetSchema, ctx.targetTable,
                        row("id", id, "name", name))
                .build();
        Allure.step("processBatch INSERT (без email) id=" + id, () ->
                ctx.deltaSink().processBatch(batch, ctx.nextBatchId()));
    }

    @When("затем в Delta sink приходит INSERT с новой колонкой email: id={int}, name={string}, email={string}")
    @Step("Delta sink: INSERT с новой колонкой email id={0}")
    public void whenInsertWithEmail(int id, String name, String email) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .insert(ctx.targetSchema, ctx.targetTable,
                        row("id", id, "name", name, "email", email))
                .build();
        Allure.step("processBatch INSERT (с email) id=" + id, () ->
                ctx.deltaSink().processBatch(batch, ctx.nextBatchId()));
    }

    @When("в Delta sink поступает DELETE для id={int}")
    @Step("Delta sink: DELETE id={0}")
    public void whenDelete(int id) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .delete(ctx.targetSchema, ctx.targetTable,
                        row("id", id, "status", "any"))
                .build();
        Allure.step("processBatch DELETE id=" + id, () ->
                ctx.deltaSink().processBatch(batch, ctx.nextBatchId()));
    }

    @When("в Delta sink поступает DELETE для id={int} с name={string}")
    @Step("Delta sink: DELETE id={0}, name={1}")
    public void whenDeleteWithName(int id, String name) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .delete(ctx.targetSchema, ctx.targetTable,
                        row("id", id, "name", name))
                .build();
        Allure.step("processBatch DELETE id=" + id, () ->
                ctx.deltaSink().processBatch(batch, ctx.nextBatchId()));
    }

    @When("в Delta sink поступает INSERT с id={int}, data={string}")
    @Step("Delta sink: INSERT id={0}, data={1}")
    public void whenInsertData(int id, String data) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .insert(ctx.targetSchema, ctx.targetTable,
                        row("id", id, "data", data))
                .build();
        Allure.step("processBatch INSERT id=" + id, () ->
                ctx.deltaSink().processBatch(batch, ctx.nextBatchId()));
    }

    // ── Then ──────────────────────────────────────────────────────────────────

    @Then("Delta таблица {string}.{string} существует")
    public void thenDeltaTableExists(String schema, String table) {
        String path = ctx.deltaDir.resolve(schema + "_" + table).toString();
        Allure.step("Проверяем существование Delta таблицы", () ->
                assertThat(DeltaTable.isDeltaTable(ctx.spark, path)).isTrue());
    }

    @Then("Delta таблица {string}.{string} содержит {int} строки/строку/строк")
    public void thenRowCount(String schema, String table, int expected) {
        String path = ctx.deltaDir.resolve(schema + "_" + table).toString();
        long count  = ctx.spark.read().format("delta").load(path).count();
        Allure.step("Проверяем количество строк = " + expected, () ->
                assertThat(count).isEqualTo(expected));
    }

    @Then("в Delta таблице {string}.{string} строка id={int} имеет status={string}")
    public void thenRowHasStatus(String schema, String table, int id, String status) {
        String path = ctx.deltaDir.resolve(schema + "_" + table).toString();
        Row    r    = ctx.spark.read().format("delta").load(path)
                .filter(col("id").equalTo(id))
                .select("status")
                .first();
        Allure.step("Проверяем status для id=" + id, () ->
                assertThat(r.getString(0)).isEqualTo(status));
    }

    @Then("в Delta таблице {string}.{string} есть колонка {string}")
    public void thenColumnExists(String schema, String table, String column) {
        String   path   = ctx.deltaDir.resolve(schema + "_" + table).toString();
        String[] fields = ctx.spark.read().format("delta").load(path).schema().fieldNames();
        Allure.step("Проверяем наличие колонки " + column, () ->
                assertThat(fields).contains(column));
    }

    @Then("в Delta таблице {string}.{string} строка id={int} имеет email={string}")
    public void thenRowHasEmail(String schema, String table, int id, String email) {
        String path = ctx.deltaDir.resolve(schema + "_" + table).toString();
        Row    r    = ctx.spark.read().format("delta").load(path)
                .filter(col("id").equalTo(id))
                .select("email")
                .first();
        Allure.step("Проверяем email для id=" + id, () ->
                assertThat(r.getString(0)).isEqualTo(email));
    }

    @Then("в Delta таблице {string}.{string} строка id={int} имеет _cdc_deleted=true")
    public void thenRowIsSoftDeleted(String schema, String table, int id) {
        String path = ctx.deltaDir.resolve(schema + "_" + table).toString();
        Row    r    = ctx.spark.read().format("delta").load(path)
                .filter(col("id").equalTo(id))
                .select(S3DeltaSink.COL_CDC_DELETED)
                .first();
        Allure.step("Проверяем _cdc_deleted=true для id=" + id, () ->
                assertThat(r.getBoolean(0)).isTrue());
    }

    @Then("в Delta таблице {string}.{string} строка id={int} отсутствует")
    public void thenRowAbsent(String schema, String table, int id) {
        String path  = ctx.deltaDir.resolve(schema + "_" + table).toString();
        long   count = ctx.spark.read().format("delta").load(path)
                .filter(col("id").equalTo(id)).count();
        Allure.step("Проверяем физическое отсутствие строки id=" + id, () ->
                assertThat(count).isZero());
    }

    @Then("в Delta таблице {string}.{string} строка id={int} имеет _cdc_op={string}")
    public void thenRowHasCdcOp(String schema, String table, int id, String op) {
        String path = ctx.deltaDir.resolve(schema + "_" + table).toString();
        Row    r    = ctx.spark.read().format("delta").load(path)
                .filter(col("id").equalTo(id))
                .select(S3DeltaSink.COL_CDC_OP)
                .first();
        Allure.step("Проверяем _cdc_op=" + op + " для id=" + id, () ->
                assertThat(r.getString(0)).isEqualTo(op));
    }

    @Then("в Delta таблице {string}.{string} строка id={int} имеет _cdc_ts_ms > 0")
    public void thenRowHasCdcTs(String schema, String table, int id) {
        String path = ctx.deltaDir.resolve(schema + "_" + table).toString();
        Row    r    = ctx.spark.read().format("delta").load(path)
                .filter(col("id").equalTo(id))
                .select(S3DeltaSink.COL_CDC_TS)
                .first();
        Allure.step("Проверяем _cdc_ts_ms > 0 для id=" + id, () ->
                assertThat(r.getLong(0)).isGreaterThan(0L));
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    @SuppressWarnings("unchecked")
    private static <K, V> Map<K, V> row(Object... kv) {
        Map<Object, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) map.put(kv[i], kv[i + 1]);
        return (Map<K, V>) map;
    }
}
