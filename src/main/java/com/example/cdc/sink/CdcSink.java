package com.example.cdc.sink;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import java.io.Serializable;

/**
 * Contract for a CDC materialization sink.
 *
 * <p>Implementations receive a micro-batch {@link Dataset} with the schema
 * produced by {@code CdcStreamProcessor.parseDebeziumMessages()}:
 * <pre>
 *   topic         STRING
 *   partition     INT
 *   offset        LONG
 *   kafka_ts      TIMESTAMP
 *   op            STRING
 *   after_json    STRING
 *   before_json   STRING
 *   source_schema STRING
 *   source_table  STRING
 *   ts_ms         LONG
 * </pre>
 *
 * <p>Implementations must be {@link Serializable} because Spark may serialize
 * the {@code foreachBatch} closure (though in practice foreachBatch runs on
 * the driver, serialization is required for the streaming plan).
 */
public interface CdcSink extends Serializable {

    /**
     * Processes a single micro-batch.
     *
     * @param batchDf parsed CDC events for this trigger
     * @param batchId monotonically increasing batch identifier
     */
    void processBatch(Dataset<Row> batchDf, long batchId) throws Exception;
}
