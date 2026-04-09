package com.example.cdc.cucumber.steps;

import com.example.cdc.support.DebeziumMessageBuilder;
import io.cucumber.java.en.*;
import io.qameta.allure.Allure;
import io.qameta.allure.Step;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import java.sql.*;
import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Cucumber step definitions for the {@code jdbc_sink.feature} scenarios.
 *
 * <p>Uses PicoContainer: {@link SharedContext} is injected via the constructor.
 * All database assertions open a fresh JDBC connection (auto-closed after use).
 */
public class JdbcSinkSteps {

    private final SharedContext ctx;

    /** PicoContainer constructor injection. */
    public JdbcSinkSteps(SharedContext ctx) {
        this.ctx = ctx;
    }

    // ── Given ─────────────────────────────────────────────────────────────────

    @Given("целевая таблица JDBC {string}.{string} с первичным ключом {string}")
    public void givenJdbcTarget(String schema, String table, String pk) {
        ctx.targetSchema = schema;
        ctx.targetTable  = table;
        ctx.primaryKey   = pk;
    }

    // ── When ──────────────────────────────────────────────────────────────────

    @When("в JDBC sink поступает INSERT с полями id={int} и name={string}")
    @Step("JDBC sink: INSERT id={0}, name={1}")
    public void whenInsert(int id, String name) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .insert(ctx.targetSchema, ctx.targetTable,
                        row("id", id, "name", name))
                .build();
        Allure.step("processBatch INSERT id=" + id, () ->
                ctx.jdbcSink().processBatch(batch, ctx.nextBatchId()));
    }

    @When("в JDBC sink поступает UPDATE: id={int}, name меняется с {string} на {string}")
    @Step("JDBC sink: UPDATE id={0}: {1} → {2}")
    public void whenUpdate(int id, String oldName, String newName) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .update(ctx.targetSchema, ctx.targetTable,
                        row("id", id, "name", oldName),
                        row("id", id, "name", newName))
                .build();
        Allure.step("processBatch UPDATE id=" + id, () ->
                ctx.jdbcSink().processBatch(batch, ctx.nextBatchId()));
    }

    @When("в JDBC sink поступает DELETE для id={int} и name={string}")
    @Step("JDBC sink: DELETE id={0}")
    public void whenDelete(int id, String name) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .delete(ctx.targetSchema, ctx.targetTable,
                        row("id", id, "name", name))
                .build();
        Allure.step("processBatch DELETE id=" + id, () ->
                ctx.jdbcSink().processBatch(batch, ctx.nextBatchId()));
    }

    @When("в JDBC sink поступает INSERT с колонками id={int}, login={string} и без email")
    @Step("JDBC sink: INSERT id={0}, login={1} (без email)")
    public void whenInsertWithoutEmail(int id, String login) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .insert(ctx.targetSchema, ctx.targetTable,
                        row("id", id, "login", login))
                .build();
        Allure.step("processBatch INSERT (без email) id=" + id, () ->
                ctx.jdbcSink().processBatch(batch, ctx.nextBatchId()));
    }

    @When("затем приходит INSERT с новой колонкой email: id={int}, login={string}, email={string}")
    @Step("JDBC sink: INSERT с новой колонкой email id={0}")
    public void whenInsertWithEmail(int id, String login, String email) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .insert(ctx.targetSchema, ctx.targetTable,
                        row("id", id, "login", login, "email", email))
                .build();
        Allure.step("processBatch INSERT (с email) id=" + id, () ->
                ctx.jdbcSink().processBatch(batch, ctx.nextBatchId()));
    }

    @When("один и тот же batch обрабатывается дважды с id={int} и val={string}")
    @Step("JDBC sink: повторная обработка batch (idempotency) id={0}")
    public void whenIdempotentReplay(int id, String val) throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(ctx.spark)
                .insert(ctx.targetSchema, ctx.targetTable,
                        row("id", id, "val", val))
                .build();
        long batchId = ctx.nextBatchId();
        Allure.step("processBatch (1-й раз)", () ->
                ctx.jdbcSink().processBatch(batch, batchId));
        Allure.step("processBatch (2-й раз, тот же batchId)", () ->
                ctx.jdbcSink().processBatch(batch, batchId));
    }

    // ── Then ──────────────────────────────────────────────────────────────────

    @Then("в PostgreSQL таблице {string}.{string} должно быть {int} строки/строку/строк")
    public void thenRowCount(String schema, String table, int expected) throws Exception {
        int actual = countRows(schema, table);
        Allure.step("Проверяем количество строк: ожидается " + expected, () ->
                assertThat(actual).isEqualTo(expected));
    }

    @Then("в PostgreSQL таблице {string}.{string} строка id={int} имеет name={string}")
    public void thenRowHasName(String schema, String table, int id, String name) throws Exception {
        String actual = queryName(schema, table, id);
        Allure.step("Проверяем name для id=" + id, () ->
                assertThat(actual).isEqualTo(name));
    }

    @Then("в PostgreSQL таблице {string}.{string} строка id={int} отсутствует")
    public void thenRowAbsent(String schema, String table, int id) throws Exception {
        int count = countById(schema, table, id);
        Allure.step("Проверяем отсутствие id=" + id, () ->
                assertThat(count).isZero());
    }

    @Then("в PostgreSQL таблице {string}.{string} есть колонка {string}")
    public void thenColumnExists(String schema, String table, String column) throws Exception {
        boolean exists = columnExists(schema, table, column);
        Allure.step("Проверяем наличие колонки " + column, () ->
                assertThat(exists).isTrue());
    }

    @Then("в PostgreSQL таблице {string}.{string} строка id={int} имеет email={string}")
    public void thenRowHasEmail(String schema, String table, int id, String email) throws Exception {
        String actual = queryEmail(schema, table, id);
        Allure.step("Проверяем email для id=" + id, () ->
                assertThat(actual).isEqualTo(email));
    }

    @Then("в PostgreSQL таблице {string}.{string} строка id={int} существует ровно {int} раз")
    public void thenRowExistsExactlyNTimes(String schema, String table, int id, int n) throws Exception {
        int count = countById(schema, table, id);
        Allure.step("Строка id=" + id + " существует ровно " + n + " раз", () ->
                assertThat(count).isEqualTo(n));
    }

    // ── JDBC helpers ──────────────────────────────────────────────────────────

    @Step("SELECT COUNT(*) FROM {schema}.{table}")
    private int countRows(String schema, String table) throws SQLException {
        try (Connection c = ctx.openConnection();
             Statement  s = c.createStatement();
             ResultSet  r = s.executeQuery(
                     "SELECT COUNT(*) FROM \"" + schema + "\".\"" + table + "\"")) {
            r.next();
            return r.getInt(1);
        }
    }

    @Step("SELECT COUNT(*) WHERE id={id} FROM {schema}.{table}")
    private int countById(String schema, String table, int id) throws SQLException {
        try (Connection c  = ctx.openConnection();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT COUNT(*) FROM \"" + schema + "\".\"" + table + "\" WHERE id = ?")) {
            ps.setInt(1, id);
            ResultSet r = ps.executeQuery();
            r.next();
            return r.getInt(1);
        }
    }

    @Step("SELECT name WHERE id={id}")
    private String queryName(String schema, String table, int id) throws SQLException {
        try (Connection c  = ctx.openConnection();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT name FROM \"" + schema + "\".\"" + table + "\" WHERE id = ?")) {
            ps.setInt(1, id);
            ResultSet r = ps.executeQuery();
            assertThat(r.next()).isTrue();
            return r.getString("name");
        }
    }

    @Step("SELECT email WHERE id={id}")
    private String queryEmail(String schema, String table, int id) throws SQLException {
        try (Connection c  = ctx.openConnection();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT email FROM \"" + schema + "\".\"" + table + "\" WHERE id = ?")) {
            ps.setInt(1, id);
            ResultSet r = ps.executeQuery();
            assertThat(r.next()).isTrue();
            return r.getString("email");
        }
    }

    @Step("CHECK column_exists {column} in {schema}.{table}")
    private boolean columnExists(String schema, String table, String column) throws SQLException {
        try (Connection c  = ctx.openConnection();
             PreparedStatement ps = c.prepareStatement(
                     "SELECT COUNT(*) FROM information_schema.columns " +
                     "WHERE table_schema = ? AND table_name = ? AND column_name = ?")) {
            ps.setString(1, schema);
            ps.setString(2, table);
            ps.setString(3, column);
            ResultSet r = ps.executeQuery();
            r.next();
            return r.getInt(1) > 0;
        }
    }

    @SuppressWarnings("unchecked")
    private static <K, V> Map<K, V> row(Object... kv) {
        Map<Object, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) map.put(kv[i], kv[i + 1]);
        return (Map<K, V>) map;
    }
}
