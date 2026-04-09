package com.example.cdc.schema;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages schema evolution for a PostgreSQL target database.
 *
 * <h2>Responsibilities</h2>
 * <ol>
 *   <li>Creates target tables on first write (DDL inferred from data values).</li>
 *   <li>Detects new columns in incoming CDC data and issues {@code ALTER TABLE ADD COLUMN}.</li>
 *   <li>Caches the current target schema per table to avoid repeated DB round-trips.</li>
 * </ol>
 *
 * <h2>Type mapping</h2>
 * Jackson deserialises JSON values to these Java types, which are mapped as follows:
 * <pre>
 *   String          → TEXT
 *   Integer         → BIGINT
 *   Long            → BIGINT
 *   Double / Float  → DOUBLE PRECISION
 *   Boolean         → BOOLEAN
 *   Map / List      → JSONB
 *   null            → TEXT  (nullable)
 * </pre>
 *
 * <p><strong>Thread-safety:</strong> Each instance is used exclusively on the
 * Spark driver within a single {@code foreachBatch} call.  The schema cache is
 * an in-memory {@link ConcurrentHashMap}; it is rebuilt from the DB if the
 * driver pod restarts.
 */
public class JdbcSchemaManager {

    private static final Logger log = LoggerFactory.getLogger(JdbcSchemaManager.class);

    /** CDC metadata columns added to every target table. */
    public static final String META_OP  = "_cdc_op";
    public static final String META_TS  = "_cdc_ts_ms";

    /** Cache: "schema.table" → Set<lowerCaseColumnName> */
    private final Map<String, Set<String>> schemaCache = new ConcurrentHashMap<>();

    private final boolean addMetadataColumns;

    public JdbcSchemaManager(boolean addMetadataColumns) {
        this.addMetadataColumns = addMetadataColumns;
    }

    // ── Public API ─────────────────────────────────────────────────────────────

    /**
     * Ensures the target table exists and contains every column present in
     * {@code incomingColumns}.  Issues {@code ALTER TABLE ADD COLUMN} for any
     * new columns detected.
     *
     * @param conn            live JDBC connection (autoCommit should be true for DDL)
     * @param targetSchema    target PostgreSQL schema
     * @param targetTable     target table name
     * @param primaryKey      primary-key column(s) used when creating the table
     * @param incomingData    sample data map (column → value) for type inference
     */
    public void ensureSchema(
            Connection conn,
            String targetSchema,
            String targetTable,
            String[] primaryKey,
            Map<String, Object> incomingData) throws SQLException {

        String key = targetSchema + "." + targetTable;

        if (!tableExists(conn, targetSchema, targetTable)) {
            createTable(conn, targetSchema, targetTable, primaryKey, incomingData);
            // Cache after creation
            schemaCache.put(key, new HashSet<>(currentColumns(conn, targetSchema, targetTable)));
            return;
        }

        // Table exists — refresh cache if not present (e.g. after driver restart)
        if (!schemaCache.containsKey(key)) {
            schemaCache.put(key, new HashSet<>(currentColumns(conn, targetSchema, targetTable)));
        }

        Set<String> existingCols = schemaCache.get(key);
        List<String> newColumns = new ArrayList<>();

        for (Map.Entry<String, Object> entry : incomingData.entrySet()) {
            String col = entry.getKey().toLowerCase();
            if (!existingCols.contains(col)) {
                newColumns.add(entry.getKey());
            }
        }

        // Metadata columns
        if (addMetadataColumns) {
            if (!existingCols.contains(META_OP.toLowerCase()))  newColumns.add(META_OP);
            if (!existingCols.contains(META_TS.toLowerCase()))  newColumns.add(META_TS);
        }

        for (String col : newColumns) {
            String pgType = postgresType(incomingData.get(col), col);
            String ddl = String.format(
                    "ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s",
                    quotedTable(targetSchema, targetTable), quotedIdentifier(col), pgType);
            log.info("Schema evolution: {}", ddl);
            try (Statement st = conn.createStatement()) {
                st.execute(ddl);
            }
            existingCols.add(col.toLowerCase());
        }
    }

    // ── DDL helpers ────────────────────────────────────────────────────────────

    private boolean tableExists(Connection conn, String schema, String table) throws SQLException {
        DatabaseMetaData meta = conn.getMetaData();
        try (ResultSet rs = meta.getTables(null, schema, table, new String[]{"TABLE"})) {
            return rs.next();
        }
    }

    private void createTable(
            Connection conn,
            String schema,
            String table,
            String[] primaryKey,
            Map<String, Object> sample) throws SQLException {

        StringBuilder ddl = new StringBuilder();
        ddl.append("CREATE TABLE IF NOT EXISTS ")
           .append(quotedTable(schema, table))
           .append(" (\n");

        Set<String> pkSet = new HashSet<>();
        for (String pk : primaryKey) pkSet.add(pk.toLowerCase());

        for (Map.Entry<String, Object> entry : sample.entrySet()) {
            String col   = entry.getKey();
            String pgType = postgresType(entry.getValue(), col);
            ddl.append("    ").append(quotedIdentifier(col)).append(" ").append(pgType);
            if (pkSet.contains(col.toLowerCase())) {
                ddl.append(" NOT NULL");
            }
            ddl.append(",\n");
        }

        if (addMetadataColumns) {
            ddl.append("    ").append(quotedIdentifier(META_OP)).append(" VARCHAR(10),\n");
            ddl.append("    ").append(quotedIdentifier(META_TS)).append(" BIGINT,\n");
        }

        // Primary key constraint
        StringJoiner pkJoiner = new StringJoiner(", ");
        for (String pk : primaryKey) pkJoiner.add(quotedIdentifier(pk));
        ddl.append("    PRIMARY KEY (").append(pkJoiner).append(")\n");
        ddl.append(")");

        log.info("Creating table: {}", ddl);
        try (Statement st = conn.createStatement()) {
            st.execute(ddl.toString());
        }
    }

    private Set<String> currentColumns(Connection conn, String schema, String table) throws SQLException {
        Set<String> cols = new LinkedHashSet<>();
        DatabaseMetaData meta = conn.getMetaData();
        try (ResultSet rs = meta.getColumns(null, schema, table, null)) {
            while (rs.next()) {
                cols.add(rs.getString("COLUMN_NAME").toLowerCase());
            }
        }
        return cols;
    }

    // ── Type mapping ───────────────────────────────────────────────────────────

    /**
     * Maps a Jackson-deserialized Java object to a PostgreSQL column type.
     */
    public static String postgresType(Object value, String columnName) {
        // Metadata columns have fixed types
        if (META_OP.equalsIgnoreCase(columnName)) return "VARCHAR(10)";
        if (META_TS.equalsIgnoreCase(columnName)) return "BIGINT";

        if (value == null)             return "TEXT";
        if (value instanceof Boolean)  return "BOOLEAN";
        if (value instanceof Integer)  return "BIGINT";
        if (value instanceof Long)     return "BIGINT";
        if (value instanceof Double)   return "DOUBLE PRECISION";
        if (value instanceof Float)    return "DOUBLE PRECISION";
        if (value instanceof Map || value instanceof List) return "JSONB";
        return "TEXT";  // String and anything else
    }

    // ── Identifier quoting ────────────────────────────────────────────────────

    public static String quotedIdentifier(String name) {
        return "\"" + name.replace("\"", "\"\"") + "\"";
    }

    public static String quotedTable(String schema, String table) {
        return quotedIdentifier(schema) + "." + quotedIdentifier(table);
    }

    // ── Cache management ──────────────────────────────────────────────────────

    /**
     * Invalidates the schema cache for a specific table.
     * Call this if you perform external DDL changes.
     */
    public void invalidate(String schema, String table) {
        schemaCache.remove(schema + "." + table);
    }

    /** Clears the entire schema cache. */
    public void invalidateAll() {
        schemaCache.clear();
    }
}
