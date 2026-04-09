package com.example.cdc.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.io.Serializable;

/**
 * Selector and configuration for the materialization sink.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class SinkConfig implements Serializable {

    /**
     * Active sink type.  Accepted values: {@code jdbc}, {@code s3}.
     */
    private String type = "jdbc";

    private JdbcConfig jdbc = new JdbcConfig();
    private S3Config s3 = new S3Config();

    // ── Getters / Setters ──────────────────────────────────────────────────────

    public String getType() { return type; }
    public void setType(String type) { this.type = type; }

    public JdbcConfig getJdbc() { return jdbc; }
    public void setJdbc(JdbcConfig jdbc) { this.jdbc = jdbc; }

    public S3Config getS3() { return s3; }
    public void setS3(S3Config s3) { this.s3 = s3; }

    public boolean isJdbc() {
        return "jdbc".equalsIgnoreCase(type);
    }

    public boolean isS3() {
        return "s3".equalsIgnoreCase(type);
    }
}
