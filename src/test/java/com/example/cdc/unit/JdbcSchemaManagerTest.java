package com.example.cdc.unit;

import com.example.cdc.schema.JdbcSchemaManager;
import io.qameta.allure.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.sql.*;
import java.util.*;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@Epic("JDBC Sink")
@Feature("Schema evolution")
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
@DisplayName("JdbcSchemaManager: DDL, type-mapping, schema evolution")
class JdbcSchemaManagerTest {

    @Mock private Connection      conn;
    @Mock private DatabaseMetaData meta;
    @Mock private ResultSet        tableRs;
    @Mock private ResultSet        columnRs;
    @Mock private Statement        stmt;

    private JdbcSchemaManager manager;

    @BeforeEach
    void setUp() throws SQLException {
        manager = new JdbcSchemaManager(true);
        when(conn.getMetaData()).thenReturn(meta);
        when(conn.createStatement()).thenReturn(stmt);
    }

    // ── postgresType() ────────────────────────────────────────────────────────

    @ParameterizedTest(name = "Java {1} → PostgreSQL {0}")
    @Story("Type mapping")
    @Description("JSON-типы Jackson корректно маппятся на PostgreSQL типы данных")
    @MethodSource("typeMappingCases")
    @DisplayName("postgresType() маппит Java-типы на PostgreSQL типы")
    void postgresType_mapsCorrectly(String expectedPgType, Object javaValue) {
        assertThat(JdbcSchemaManager.postgresType(javaValue, "col"))
                .isEqualTo(expectedPgType);
    }

    static Stream<Arguments> typeMappingCases() {
        return Stream.of(
                Arguments.of("TEXT",             null),
                Arguments.of("TEXT",             "hello"),
                Arguments.of("BIGINT",           42),
                Arguments.of("BIGINT",           9999999999L),
                Arguments.of("DOUBLE PRECISION", 3.14),
                Arguments.of("DOUBLE PRECISION", 2.7f),
                Arguments.of("BOOLEAN",          true),
                Arguments.of("BOOLEAN",          false),
                Arguments.of("JSONB",            Map.of("a", 1)),
                Arguments.of("JSONB",            List.of(1, 2, 3))
        );
    }

    @Test
    @Story("Type mapping")
    @DisplayName("postgresType() возвращает фиксированные типы для metadata-колонок")
    void postgresType_fixedTypesForMetadataColumns() {
        assertThat(JdbcSchemaManager.postgresType("anything", "_cdc_op"))
                .isEqualTo("VARCHAR(10)");
        assertThat(JdbcSchemaManager.postgresType("anything", "_cdc_ts_ms"))
                .isEqualTo("BIGINT");
    }

    // ── quotedIdentifier() / quotedTable() ────────────────────────────────────

    @Test
    @Story("Идентификаторы")
    @DisplayName("quotedIdentifier() оборачивает в двойные кавычки")
    void quotedIdentifier_wrapsInDoubleQuotes() {
        assertThat(JdbcSchemaManager.quotedIdentifier("my_col"))
                .isEqualTo("\"my_col\"");
    }

    @Test
    @Story("Идентификаторы")
    @DisplayName("quotedIdentifier() экранирует внутренние кавычки")
    void quotedIdentifier_escapesInternalQuotes() {
        assertThat(JdbcSchemaManager.quotedIdentifier("col\"name"))
                .isEqualTo("\"col\"\"name\"");
    }

    @Test
    @Story("Идентификаторы")
    @DisplayName("quotedTable() формирует 'schema'.'table'")
    void quotedTable_formatsSchemaAndTable() {
        assertThat(JdbcSchemaManager.quotedTable("public", "users"))
                .isEqualTo("\"public\".\"users\"");
    }

    // ── ensureSchema() — создание таблицы ─────────────────────────────────────

    @Test
    @Story("Schema evolution")
    @Description("Если таблицы не существует, ensureSchema() выполняет CREATE TABLE")
    @DisplayName("ensureSchema() создаёт новую таблицу при первом вызове")
    void ensureSchema_createsTableWhenNotExists() throws SQLException {
        // Таблицы не существует
        when(meta.getTables(any(), eq("public"), eq("users"), any()))
                .thenReturn(tableRs);
        when(tableRs.next()).thenReturn(false);

        // После создания — симулируем наличие колонок для кэша
        when(meta.getColumns(any(), eq("public"), eq("users"), any()))
                .thenReturn(columnRs);
        when(columnRs.next()).thenReturn(false);

        Map<String, Object> sample = new LinkedHashMap<>();
        sample.put("id",   1);
        sample.put("name", "Alice");

        Allure.step("Вызываем ensureSchema для несуществующей таблицы", () ->
                manager.ensureSchema(conn, "public", "users", new String[]{"id"}, sample));

        Allure.step("Проверяем, что был вызван CREATE TABLE", () ->
                verify(stmt, times(1)).execute(argThat(sql ->
                        sql.contains("CREATE TABLE") && sql.contains("\"public\".\"users\""))));
    }

    @Test
    @Story("Schema evolution")
    @Description("При появлении новой колонки в данных выполняется ALTER TABLE ADD COLUMN")
    @DisplayName("ensureSchema() добавляет новые колонки через ALTER TABLE")
    void ensureSchema_addsNewColumnsViaAlterTable() throws SQLException {
        // Таблица уже существует
        when(meta.getTables(any(), eq("public"), eq("users"), any()))
                .thenReturn(tableRs);
        when(tableRs.next()).thenReturn(true);

        // В таблице уже есть колонки id, name (и метаданные)
        when(meta.getColumns(any(), eq("public"), eq("users"), any()))
                .thenReturn(columnRs);
        when(columnRs.next())
                .thenReturn(true).thenReturn(true).thenReturn(true).thenReturn(true)
                .thenReturn(false);
        when(columnRs.getString("COLUMN_NAME"))
                .thenReturn("id").thenReturn("name").thenReturn("_cdc_op").thenReturn("_cdc_ts_ms");

        // Новые данные содержат колонку email, которой нет в таблице
        Map<String, Object> incomingData = new LinkedHashMap<>();
        incomingData.put("id",    1);
        incomingData.put("name",  "Alice");
        incomingData.put("email", "alice@example.com");

        Allure.step("Вызываем ensureSchema с новой колонкой email", () ->
                manager.ensureSchema(conn, "public", "users", new String[]{"id"}, incomingData));

        Allure.step("Проверяем ALTER TABLE ADD COLUMN для email", () ->
                verify(stmt, times(1)).execute(argThat(sql ->
                        sql.contains("ALTER TABLE") &&
                        sql.contains("ADD COLUMN") &&
                        sql.contains("email"))));
    }

    @Test
    @Story("Schema evolution")
    @DisplayName("ensureSchema() не выполняет DDL если схема не изменилась")
    void ensureSchema_doesNotAlterWhenSchemaUnchanged() throws SQLException {
        when(meta.getTables(any(), eq("public"), eq("users"), any()))
                .thenReturn(tableRs);
        when(tableRs.next()).thenReturn(true);

        when(meta.getColumns(any(), eq("public"), eq("users"), any()))
                .thenReturn(columnRs);
        when(columnRs.next())
                .thenReturn(true).thenReturn(true).thenReturn(true).thenReturn(true)
                .thenReturn(false);
        when(columnRs.getString("COLUMN_NAME"))
                .thenReturn("id").thenReturn("name").thenReturn("_cdc_op").thenReturn("_cdc_ts_ms");

        Map<String, Object> data = Map.of("id", 1, "name", "Alice");

        manager.ensureSchema(conn, "public", "users", new String[]{"id"}, data);

        // Второй вызов с тем же набором колонок — использует кэш, не ходит в БД снова
        manager.ensureSchema(conn, "public", "users", new String[]{"id"}, data);

        verify(stmt, never()).execute(argThat(sql -> sql.contains("ALTER TABLE")));
        // getMetaData вызывается только один раз (первый вызов — кэш пустой)
        verify(meta, times(1)).getColumns(any(), any(), any(), any());
    }

    // ── Cache invalidation ────────────────────────────────────────────────────

    @Test
    @Story("Cache management")
    @DisplayName("invalidate() очищает кэш для одной таблицы")
    void invalidate_clearsCacheForSpecificTable() throws SQLException {
        setupExistingTableWithColumns("id", "name");

        Map<String, Object> data = Map.of("id", 1, "name", "X");
        manager.ensureSchema(conn, "public", "users", new String[]{"id"}, data);

        // Сбрасываем кэш
        manager.invalidate("public", "users");

        // Второй вызов должен снова обратиться к БД
        setupExistingTableWithColumns("id", "name");
        manager.ensureSchema(conn, "public", "users", new String[]{"id"}, data);

        verify(meta, times(2)).getColumns(any(), any(), any(), any());
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private void setupExistingTableWithColumns(String... columns) throws SQLException {
        when(meta.getTables(any(), eq("public"), eq("users"), any()))
                .thenReturn(tableRs);
        when(tableRs.next()).thenReturn(true);

        ResultSet colRs = mock(ResultSet.class);
        when(meta.getColumns(any(), eq("public"), eq("users"), any()))
                .thenReturn(colRs);

        // Строим цепочку next(): true для каждой колонки, потом false
        Boolean[] nexts = new Boolean[columns.length + 1];
        for (int i = 0; i < columns.length; i++) nexts[i] = true;
        nexts[columns.length] = false;
        when(colRs.next()).thenReturn(nexts[0], Arrays.copyOfRange(nexts, 1, nexts.length));

        String[] colNames = Arrays.copyOf(columns, columns.length);
        if (colNames.length > 0) {
            when(colRs.getString("COLUMN_NAME"))
                    .thenReturn(colNames[0],
                            Arrays.copyOfRange(colNames, 1, colNames.length));
        }
    }
}
