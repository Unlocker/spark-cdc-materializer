package com.example.cdc.unit;

import com.example.cdc.config.AppConfig;
import io.qameta.allure.Description;
import io.qameta.allure.Feature;
import io.qameta.allure.Step;
import io.qameta.allure.Story;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.*;

@Feature("Configuration")
@DisplayName("AppConfig: загрузка YAML, env-переменные, валидация")
class AppConfigTest {

    @TempDir
    Path tempDir;

    // ── Успешная загрузка ─────────────────────────────────────────────────────

    @Test
    @Story("YAML загрузка")
    @Description("Корректный YAML с одной таблицей успешно десериализуется")
    @DisplayName("fromFile() загружает минимально допустимый конфиг")
    void fromFile_loadsMinimalValidConfig() throws IOException {
        Path yaml = writeYaml("""
                kafka:
                  bootstrapServers: "kafka:9092"
                  topicPrefix: "dbserver1"
                tables:
                  - schema: "public"
                    table: "users"
                    primaryKey: "id"
                sink:
                  type: "jdbc"
                  jdbc:
                    url: "jdbc:postgresql://localhost:5432/db"
                    user: "admin"
                    password: "secret"
                """);

        AppConfig cfg = loadConfig(yaml.toString());

        assertThat(cfg.getKafka().getBootstrapServers()).isEqualTo("kafka:9092");
        assertThat(cfg.getTables()).hasSize(1);
        assertThat(cfg.getTables().get(0).getTable()).isEqualTo("users");
        assertThat(cfg.getSink().getType()).isEqualTo("jdbc");
    }

    @Test
    @Story("YAML загрузка")
    @DisplayName("fromFile() корректно маппит S3 конфигурацию")
    void fromFile_loadsS3SinkConfig() throws IOException {
        Path yaml = writeYaml("""
                tables:
                  - schema: "public"
                    table: "events"
                    primaryKey: "id"
                sink:
                  type: "s3"
                  s3:
                    bucket: "my-lake"
                    prefix: "cdc"
                    deleteStrategy: "HARD"
                """);

        AppConfig cfg = loadConfig(yaml.toString());

        assertThat(cfg.getSink().isS3()).isTrue();
        assertThat(cfg.getSink().getS3().getBucket()).isEqualTo("my-lake");
        assertThat(cfg.getSink().getS3().getDeleteStrategy()).isEqualTo("HARD");
    }

    // ── Env-переменные ────────────────────────────────────────────────────────

    @Test
    @Story("Env-переменные")
    @Description("${ENV_VAR} в YAML подставляется из реального окружения")
    @DisplayName("fromFile() подставляет PATH из переменных окружения")
    void fromFile_substitutesEnvVariable() throws IOException {
        // PATH — почти гарантированно присутствует в любом окружении
        String envVar = "PATH";
        String envValue = System.getenv(envVar);
        assumeThat(envValue).isNotNull();

        Path yaml = writeYaml("""
                tables:
                  - schema: "public"
                    table: "t"
                    primaryKey: "id"
                sink:
                  type: "jdbc"
                  jdbc:
                    url: "jdbc:postgresql://localhost/db"
                    user: "u"
                    password: "${%s}"
                """.formatted(envVar));

        AppConfig cfg = loadConfig(yaml.toString());
        assertThat(cfg.getSink().getJdbc().getPassword()).isEqualTo(envValue);
    }

    @Test
    @Story("Env-переменные")
    @DisplayName("fromFile() бросает исключение если env-переменная не задана")
    void fromFile_throwsWhenEnvVariableMissing() throws IOException {
        Path yaml = writeYaml("""
                tables:
                  - schema: "public"
                    table: "t"
                    primaryKey: "id"
                sink:
                  type: "jdbc"
                  jdbc:
                    url: "jdbc:postgresql://localhost/db"
                    user: "${NONEXISTENT_VAR_XYZ_12345}"
                    password: "p"
                """);

        assertThatThrownBy(() -> loadConfig(yaml.toString()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("NONEXISTENT_VAR_XYZ_12345");
    }

    // ── Валидация ─────────────────────────────────────────────────────────────

    @Test
    @Story("Валидация конфига")
    @DisplayName("validate() бросает исключение при пустом списке таблиц")
    void validate_throwsWhenNoTablesConfigured() throws IOException {
        Path yaml = writeYaml("""
                sink:
                  type: "jdbc"
                """);

        assertThatThrownBy(() -> loadConfig(yaml.toString()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("table");
    }

    @Test
    @Story("Валидация конфига")
    @DisplayName("validate() бросает исключение при неизвестном типе sink")
    void validate_throwsForUnknownSinkType() throws IOException {
        Path yaml = writeYaml("""
                tables:
                  - schema: "public"
                    table: "t"
                    primaryKey: "id"
                sink:
                  type: "kafka"
                """);

        assertThatThrownBy(() -> loadConfig(yaml.toString()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("kafka");
    }

    @Test
    @Story("Валидация конфига")
    @DisplayName("validate() бросает исключение если primaryKey не задан")
    void validate_throwsWhenPrimaryKeyMissing() throws IOException {
        Path yaml = writeYaml("""
                tables:
                  - schema: "public"
                    table: "t"
                sink:
                  type: "jdbc"
                """);

        assertThatThrownBy(() -> loadConfig(yaml.toString()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("primaryKey");
    }

    @Test
    @Story("tableConfigMap")
    @DisplayName("tableConfigMap() строит корректный lookup по 'schema.table'")
    void tableConfigMap_buildCorrectLookup() throws IOException {
        Path yaml = writeYaml("""
                tables:
                  - schema: "public"
                    table: "users"
                    primaryKey: "id"
                  - schema: "inventory"
                    table: "products"
                    primaryKey: "sku"
                sink:
                  type: "jdbc"
                  jdbc:
                    url: "jdbc:postgresql://localhost/db"
                    user: "u"
                    password: "p"
                """);

        AppConfig cfg = loadConfig(yaml.toString());
        var map = cfg.tableConfigMap();

        assertThat(map).containsKeys("public.users", "inventory.products");
        assertThat(map.get("public.users").getPrimaryKey()).isEqualTo("id");
        assertThat(map.get("inventory.products").getPrimaryKey()).isEqualTo("sku");
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    @Step("Записываем тестовый YAML в {path}")
    private Path writeYaml(String content) throws IOException {
        Path f = tempDir.resolve("test-config.yaml");
        Files.writeString(f, content);
        return f;
    }

    @Step("Загружаем AppConfig из {path}")
    private AppConfig loadConfig(String path) throws IOException {
        return AppConfig.fromFile(path);
    }

    private static <T> org.assertj.core.api.AbstractStringAssert<?> assumeThat(T value) {
        return assertThat(value != null ? value.toString() : null);
    }
}
