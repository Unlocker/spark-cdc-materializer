package com.example.cdc.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Root application configuration.  Loaded from a YAML file at startup.
 *
 * <p>Environment variable substitution: any value of the form {@code ${ENV_VAR}}
 * is replaced with the actual env-var value at load time.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class AppConfig implements Serializable {

    private KafkaConfig kafka = new KafkaConfig();
    private List<TableConfig> tables = new ArrayList<>();
    private SinkConfig sink = new SinkConfig();
    private StreamingConfig streaming = new StreamingConfig();

    // ── Factory ────────────────────────────────────────────────────────────────

    private static final ObjectMapper YAML_MAPPER = new ObjectMapper(new YAMLFactory());

    /**
     * Loads and validates configuration from a YAML file.
     * Supports {@code ${ENV_VAR}} placeholders in string values.
     */
    public static AppConfig fromFile(String path) throws IOException {
        String rawYaml = new String(new File(path).toURI().toURL().openStream().readAllBytes());
        rawYaml = substituteEnvVars(rawYaml);
        AppConfig cfg = YAML_MAPPER.readValue(rawYaml, AppConfig.class);
        cfg.validate();
        return cfg;
    }

    /**
     * Loads configuration from the classpath (used in tests).
     */
    public static AppConfig fromClasspath(String resourceName) throws IOException {
        try (InputStream in = AppConfig.class.getClassLoader().getResourceAsStream(resourceName)) {
            if (in == null) throw new IOException("Resource not found: " + resourceName);
            String rawYaml = substituteEnvVars(new String(in.readAllBytes()));
            return YAML_MAPPER.readValue(rawYaml, AppConfig.class);
        }
    }

    /**
     * Replaces {@code ${ENV_VAR}} tokens with the corresponding environment variable value.
     * Throws {@link IllegalStateException} if a referenced variable is not set.
     */
    private static String substituteEnvVars(String yaml) {
        StringBuilder sb = new StringBuilder(yaml);
        int start;
        while ((start = sb.indexOf("${")) >= 0) {
            int end = sb.indexOf("}", start);
            if (end < 0) break;
            String varName = sb.substring(start + 2, end);
            String value = System.getenv(varName);
            if (value == null) {
                throw new IllegalStateException(
                        "Required environment variable not set: " + varName);
            }
            sb.replace(start, end + 1, value);
        }
        return sb.toString();
    }

    /**
     * Basic sanity checks.
     */
    public void validate() {
        if (tables == null || tables.isEmpty()) {
            throw new IllegalStateException("At least one table must be configured under 'tables'");
        }
        tables.forEach(t -> {
            if (t.getTable() == null || t.getTable().isBlank()) {
                throw new IllegalStateException("Each table entry must have a non-empty 'table' field");
            }
            if (t.getPrimaryKey() == null || t.getPrimaryKey().isBlank()) {
                throw new IllegalStateException("Table " + t.sourceKey() + " must have a 'primaryKey' configured");
            }
        });
        if (!sink.isJdbc() && !sink.isS3()) {
            throw new IllegalStateException("sink.type must be 'jdbc' or 's3', got: " + sink.getType());
        }
    }

    /**
     * Builds a lookup map: {@code "schema.table" → TableConfig}.
     */
    public Map<String, TableConfig> tableConfigMap() {
        Map<String, TableConfig> map = new HashMap<>();
        for (TableConfig tc : tables) {
            map.put(tc.sourceKey(), tc);
        }
        return map;
    }

    // ── Getters / Setters ──────────────────────────────────────────────────────

    public KafkaConfig getKafka() { return kafka; }
    public void setKafka(KafkaConfig kafka) { this.kafka = kafka; }

    public List<TableConfig> getTables() { return tables; }
    public void setTables(List<TableConfig> tables) { this.tables = tables; }

    public SinkConfig getSink() { return sink; }
    public void setSink(SinkConfig sink) { this.sink = sink; }

    public StreamingConfig getStreaming() { return streaming; }
    public void setStreaming(StreamingConfig streaming) { this.streaming = streaming; }
}
