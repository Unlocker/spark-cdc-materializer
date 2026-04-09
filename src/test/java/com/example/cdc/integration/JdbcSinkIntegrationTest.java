package com.example.cdc.integration;

import com.example.cdc.config.*;
import com.example.cdc.sink.JdbcSink;
import com.example.cdc.support.DebeziumMessageBuilder;
import com.example.cdc.support.SparkTestSupport;
import io.qameta.allure.*;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.*;
import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Интеграционные тесты JdbcSink с реальной PostgreSQL через Testcontainers.
 *
 * <p>Контейнер PostgreSQL запускается один раз для всего класса и переиспользуется
 * между тестами для скорости. Каждый тест работает со своей изолированной таблицей.
 */
@Epic("JDBC Sink")
@Feature("JDBC Integration")
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@DisplayName("JdbcSink: интеграционные тесты с PostgreSQL")
class JdbcSinkIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>("postgres:15-alpine")
                    .withDatabaseName("testdb")
                    .withUsername("test")
                    .withPassword("test");

    private static SparkSession spark;
    private AppConfig           config;
    private JdbcSink            sink;

    @BeforeAll
    static void initSpark() {
        spark = SparkTestSupport.spark();
    }

    @BeforeEach
    void setUp() {
        config = buildConfig();
        sink   = new JdbcSink(config);
    }

    // ── INSERT ────────────────────────────────────────────────────────────────

    @Test
    @Order(1)
    @Story("INSERT")
    @Description("CDC INSERT события создают строки в целевой таблице PostgreSQL")
    @DisplayName("processBatch() создаёт строки при INSERT (op=c)")
    void processBatch_insertsNewRows() throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(spark)
                .insert("public", "users", row("id", 1, "name", "Alice"))
                .insert("public", "users", row("id", 2, "name", "Bob"))
                .build();

        Allure.step("Выполняем processBatch с 2 INSERT событиями", () ->
                sink.processBatch(batch, 1L));

        Allure.step("Проверяем строки в PostgreSQL", () -> {
            try (Connection conn = openConn();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT id, name FROM public.users ORDER BY id")) {

                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt("id")).isEqualTo(1);
                assertThat(rs.getString("name")).isEqualTo("Alice");

                assertThat(rs.next()).isTrue();
                assertThat(rs.getInt("id")).isEqualTo(2);
                assertThat(rs.getString("name")).isEqualTo("Bob");

                assertThat(rs.next()).isFalse();
            }
        });
    }

    // ── UPDATE / UPSERT ───────────────────────────────────────────────────────

    @Test
    @Order(2)
    @Story("UPSERT")
    @Description("CDC UPDATE обновляет строку; повторный INSERT (idempotency) не дублирует")
    @DisplayName("processBatch() обновляет строку при UPDATE (op=u)")
    void processBatch_updatesExistingRow() throws Exception {
        // Ensure row exists first
        sink.processBatch(
                DebeziumMessageBuilder.batch(spark)
                        .insert("public", "users", row("id", 10, "name", "Charlie"))
                        .build(), 2L);

        // Now update
        Dataset<Row> updateBatch = DebeziumMessageBuilder.batch(spark)
                .update("public", "users",
                        row("id", 10, "name", "Charlie"),
                        row("id", 10, "name", "Charlie-Updated"))
                .build();

        Allure.step("Выполняем UPDATE событие", () ->
                sink.processBatch(updateBatch, 3L));

        Allure.step("Проверяем обновлённое значение", () -> {
            try (Connection conn = openConn();
                 PreparedStatement ps = conn.prepareStatement(
                         "SELECT name FROM public.users WHERE id = 10")) {
                ResultSet rs = ps.executeQuery();
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString("name")).isEqualTo("Charlie-Updated");
            }
        });
    }

    // ── DELETE ────────────────────────────────────────────────────────────────

    @Test
    @Order(3)
    @Story("DELETE")
    @Description("CDC DELETE физически удаляет строку из таблицы")
    @DisplayName("processBatch() удаляет строку при DELETE (op=d)")
    void processBatch_deletesRow() throws Exception {
        // Insert then delete
        sink.processBatch(
                DebeziumMessageBuilder.batch(spark)
                        .insert("public", "users", row("id", 99, "name", "ToDelete"))
                        .build(), 4L);

        Dataset<Row> deleteBatch = DebeziumMessageBuilder.batch(spark)
                .delete("public", "users", row("id", 99, "name", "ToDelete"))
                .build();

        Allure.step("Выполняем DELETE событие", () ->
                sink.processBatch(deleteBatch, 5L));

        Allure.step("Проверяем что строка удалена", () -> {
            try (Connection conn = openConn();
                 PreparedStatement ps = conn.prepareStatement(
                         "SELECT COUNT(*) FROM public.users WHERE id = 99")) {
                ResultSet rs = ps.executeQuery();
                rs.next();
                assertThat(rs.getInt(1)).isZero();
            }
        });
    }

    // ── Schema evolution ──────────────────────────────────────────────────────

    @Test
    @Order(4)
    @Story("Schema evolution")
    @Description("""
            Новые колонки в CDC payload автоматически добавляются через
            ALTER TABLE ADD COLUMN IF NOT EXISTS без потери существующих данных.
            """)
    @DisplayName("processBatch() добавляет новую колонку через ALTER TABLE")
    void processBatch_addsNewColumnViaSchemaEvolution() throws Exception {
        // Первый batch — без колонки email
        sink.processBatch(
                DebeziumMessageBuilder.batch(spark)
                        .insert("public", "accounts", row("id", 1, "login", "admin"))
                        .build(), 6L);

        // Второй batch — появилась колонка email
        Dataset<Row> batchWithEmail = DebeziumMessageBuilder.batch(spark)
                .insert("public", "accounts", row("id", 2, "login", "user1", "email", "u@x.com"))
                .build();

        Allure.step("Выполняем batch с новой колонкой email", () ->
                sink.processBatch(batchWithEmail, 7L));

        Allure.step("Проверяем что колонка email появилась в схеме", () -> {
            try (Connection conn = openConn();
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT column_name FROM information_schema.columns " +
                         "WHERE table_schema='public' AND table_name='accounts' " +
                         "ORDER BY ordinal_position")) {

                List<String> cols = new ArrayList<>();
                while (rs.next()) cols.add(rs.getString("column_name"));
                assertThat(cols).contains("id", "login", "email");
            }
        });

        Allure.step("Проверяем значения email для строки id=2", () -> {
            try (Connection conn = openConn();
                 PreparedStatement ps = conn.prepareStatement(
                         "SELECT email FROM public.accounts WHERE id = 2")) {
                ResultSet rs = ps.executeQuery();
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString("email")).isEqualTo("u@x.com");
            }
        });
    }

    // ── Idempotency ───────────────────────────────────────────────────────────

    @Test
    @Order(5)
    @Story("Idempotency")
    @Description("Повторная обработка одного batch (одинаковый batchId) не дублирует строки")
    @DisplayName("processBatch() идемпотентен при повторной обработке")
    void processBatch_isIdempotentOnReplay() throws Exception {
        Dataset<Row> batch = DebeziumMessageBuilder.batch(spark)
                .insert("public", "idempotency_test", row("id", 1, "val", "A"))
                .build();

        Allure.step("Обрабатываем batch дважды (симуляция replay)", () -> {
            sink.processBatch(batch, 10L);
            sink.processBatch(batch, 10L);
        });

        Allure.step("Строка должна существовать ровно 1 раз", () -> {
            try (Connection conn = openConn();
                 PreparedStatement ps = conn.prepareStatement(
                         "SELECT COUNT(*) FROM public.idempotency_test WHERE id = 1")) {
                ResultSet rs = ps.executeQuery();
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(1);
            }
        });
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    @Step("Создаём AppConfig с PostgreSQL URL из Testcontainer")
    private AppConfig buildConfig() {
        JdbcConfig jdbc = new JdbcConfig();
        jdbc.setUrl(POSTGRES.getJdbcUrl());
        jdbc.setUser(POSTGRES.getUsername());
        jdbc.setPassword(POSTGRES.getPassword());
        jdbc.setBatchSize(100);
        jdbc.setAddMetadataColumns(true);

        SinkConfig sinkConfig = new SinkConfig();
        sinkConfig.setType("jdbc");
        sinkConfig.setJdbc(jdbc);

        TableConfig users = tableConf("public", "users",     "id");
        TableConfig accts = tableConf("public", "accounts",  "id");
        TableConfig idem  = tableConf("public", "idempotency_test", "id");

        AppConfig cfg = new AppConfig();
        cfg.setTables(List.of(users, accts, idem));
        cfg.setSink(sinkConfig);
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

    private Connection openConn() throws SQLException {
        return DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    /** Compact Map.of()-like builder for ordered maps. */
    @SuppressWarnings("unchecked")
    private static <K, V> Map<K, V> row(Object... kv) {
        Map<Object, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) map.put(kv[i], kv[i + 1]);
        return (Map<K, V>) map;
    }
}
