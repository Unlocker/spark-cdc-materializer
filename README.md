# Spark CDC Materializer

Spark Structured Streaming job that consumes **Debezium CDC events from Kafka** and materialises them into either:

| Sink | Format | Schema evolution |
|---|---|---|
| PostgreSQL (JDBC) | Live tables | `ALTER TABLE ADD COLUMN IF NOT EXISTS` |
| S3 / Object Storage | Delta Lake | `withSchemaEvolution()` (Delta 3.x MERGE) |

Deployable in a **Kubernetes** cluster via [kubeflow/spark-operator](https://github.com/kubeflow/spark-operator).

---

## Architecture

```
Kafka (Debezium)
    │
    │  Topics: {prefix}.{schema}.{table}
    │
    ▼
CdcStreamProcessor (Spark Structured Streaming)
    │
    │  1. subscribePattern → all configured tables
    │  2. get_json_object  → extract op / after_json / before_json
    │     (handles both schemas.enable=true and false)
    │  3. foreachBatch
    │
    ├──▶ JdbcSink
    │       ├── JdbcSchemaManager:  CREATE TABLE / ALTER TABLE ADD COLUMN
    │       ├── foreachPartition:   INSERT … ON CONFLICT DO UPDATE (upsert)
    │       └── foreachPartition:   DELETE … WHERE pk = ?
    │
    └──▶ S3DeltaSink
            ├── DeltaTable.merge() with withSchemaEvolution()
            └── Soft delete (_cdc_deleted=true) or hard delete
```

---

## Project layout

```
spark-cdc-materializer/
├── pom.xml                          Maven build, uber-jar via shade plugin
├── Dockerfile                       Multi-stage build
├── src/main/java/com/example/cdc/
│   ├── CdcApplication.java          Entry point
│   ├── config/                      AppConfig, KafkaConfig, SinkConfig, …
│   ├── model/                       Operation, CdcRecord
│   ├── processor/
│   │   └── CdcStreamProcessor.java  Kafka read + Debezium parsing
│   ├── schema/
│   │   └── JdbcSchemaManager.java   DDL schema evolution for JDBC
│   └── sink/
│       ├── CdcSink.java             Interface
│       ├── JdbcSink.java            PostgreSQL JDBC implementation
│       └── S3DeltaSink.java         Delta Lake (S3) implementation
├── src/main/resources/
│   └── application.yaml             Config template
└── k8s/
    ├── rbac.yaml                    ServiceAccount + Role + RoleBinding
    ├── configmap.yaml               application.yaml as ConfigMap
    ├── secret.yaml                  Credentials (replace before apply)
    └── spark-application.yaml      SparkApplication CRD
```

---

## Quick start

### 1. Configure

Edit `src/main/resources/application.yaml` (or override via ConfigMap):

```yaml
kafka:
  bootstrapServers: "kafka:9092"
  topicPrefix: "dbserver1"          # matches Debezium connector topic.prefix

tables:
  - schema: "public"
    table: "users"
    primaryKey: "id"

sink:
  type: "jdbc"                       # or "s3"
  jdbc:
    url: "jdbc:postgresql://pg:5432/analytics"
    user: "${JDBC_USER}"
    password: "${JDBC_PASSWORD}"
```

### 2. Build

```bash
mvn package -DskipTests
# Produces: target/spark-cdc-materializer-1.0.0-SNAPSHOT-uber.jar
```

### 3. Local test (spark-submit)

```bash
spark-submit \
  --class com.example.cdc.CdcApplication \
  --master local[4] \
  target/spark-cdc-materializer-1.0.0-SNAPSHOT-uber.jar \
  src/main/resources/application.yaml
```

### 4. Build & push Docker image

```bash
docker build -t your-registry/spark-cdc-materializer:1.0.0 .
docker push your-registry/spark-cdc-materializer:1.0.0
```

Update `image:` in `k8s/spark-application.yaml`.

### 5. Deploy to Kubernetes

```bash
# Install spark-operator (once)
helm install spark-operator spark-operator/spark-operator \
  --namespace spark-operator --create-namespace --set webhook.enable=true

# Deploy the job
kubectl apply -f k8s/rbac.yaml
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/secret.yaml       # ← put real creds here
kubectl apply -f k8s/spark-application.yaml

# Monitor
kubectl get sparkapplication -n spark-cdc -w
kubectl logs -n spark-cdc -l spark-role=driver -f
```

---

## Debezium connector requirements

```json
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "topic.prefix": "dbserver1",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.schemas.enable": "false",
  "key.converter": "org.apache.kafka.connect.json.JsonConverter",
  "key.converter.schemas.enable": "false",
  "slot.name": "debezium_slot",
  "publication.name": "debezium_pub"
}
```

Set `schemaEnvelopeEnabled: false` in the config (default).  
For Avro + Schema Registry, additional deserialization code is required.

---

## Schema evolution

| Scenario | JDBC sink | S3/Delta sink |
|---|---|---|
| New column added in source | `ALTER TABLE ADD COLUMN IF NOT EXISTS` on next batch | Automatic via `withSchemaEvolution()` |
| Column type widened (e.g. INT→BIGINT) | Handled by PostgreSQL implicit cast | Delta handles compatible widening |
| Column removed in source | Column kept in target (nullable) | Column kept in Delta table |
| Table truncated (op=t) | Ignored (safe) | Ignored (safe) |

---

## Key design decisions

| Topic | Decision | Rationale |
|---|---|---|
| Schema parsing | `get_json_object` in Spark SQL | Works for flat and envelope Debezium JSON without pre-defined schema |
| Upsert (JDBC) | `INSERT … ON CONFLICT DO UPDATE … WHERE _cdc_ts_ms < EXCLUDED._cdc_ts_ms` | Idempotent: safe re-processing of Kafka offsets |
| Schema evolution (JDBC) | `ALTER TABLE … ADD COLUMN IF NOT EXISTS` on driver before `foreachPartition` | Sequentialises DDL; writes stay parallel |
| Upsert (Delta) | `DeltaTable.merge().withSchemaEvolution()` | ACID, automatic column addition, no manual DDL |
| Deletes (S3) | Configurable SOFT/HARD per table | Soft keeps full history; hard reclaims space |
| Checkpointing | External path (S3 or PVC) | Survives driver pod restart in Kubernetes |
| Serialisation | Config classes implement `Serializable`; SparkSession via `SparkSession.active()` | Avoids broadcasting non-serializable objects |

---

## Environment variables (Secret)

| Variable | Description |
|---|---|
| `SINK_TYPE` | `jdbc` or `s3` |
| `JDBC_URL` | PostgreSQL JDBC URL |
| `JDBC_USER` | DB user |
| `JDBC_PASSWORD` | DB password |
| `AWS_ACCESS_KEY_ID` | S3 access key (empty = use IAM/IRSA) |
| `AWS_SECRET_ACCESS_KEY` | S3 secret key |
| `S3_BUCKET` | Target S3 bucket |
| `CHECKPOINT_LOCATION` | Spark checkpoint path (`s3a://…` or `/mnt/…`) |
