package com.example.cdc.model;

/**
 * Debezium CDC operation codes.
 */
public enum Operation {

    /** Row created / INSERT. */
    CREATE("c"),

    /** Row updated / UPDATE. */
    UPDATE("u"),

    /** Row deleted / DELETE. */
    DELETE("d"),

    /** Snapshot read — treated as UPSERT. */
    READ("r"),

    /** Truncate table event (Debezium 1.6+). */
    TRUNCATE("t");

    private final String code;

    Operation(String code) {
        this.code = code;
    }

    public String getCode() {
        return code;
    }

    /**
     * Parses the single-letter Debezium op code.
     * Returns {@code null} for unknown/null codes instead of throwing.
     */
    public static Operation fromCode(String code) {
        if (code == null) return null;
        for (Operation op : values()) {
            if (op.code.equals(code)) return op;
        }
        return null;
    }

    /**
     * Returns {@code true} for operations that result in an UPSERT
     * (create, update, snapshot read).
     */
    public boolean isUpsert() {
        return this == CREATE || this == UPDATE || this == READ;
    }

    public boolean isDelete() {
        return this == DELETE;
    }

    public boolean isTruncate() {
        return this == TRUNCATE;
    }
}
