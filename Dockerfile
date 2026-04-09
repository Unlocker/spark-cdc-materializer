# ─────────────────────────────────────────────────────────────────────────────
# Multi-stage Docker build for the CDC Materializer Spark application.
#
# Stage 1 (builder): compiles the Maven project and produces the uber-jar.
# Stage 2 (runtime): uses the official Spark image and adds the uber-jar.
#
# Build:
#   docker build -t your-registry.example.com/spark-cdc-materializer:1.0.0 .
#   docker push your-registry.example.com/spark-cdc-materializer:1.0.0
# ─────────────────────────────────────────────────────────────────────────────

# ── Stage 1: Build ─────────────────────────────────────────────────────────
FROM maven:3.9.5-eclipse-temurin-11 AS builder

WORKDIR /build
COPY pom.xml .
# Download dependencies first (Docker layer cache optimisation)
RUN mvn dependency:go-offline -q

COPY src ./src
RUN mvn package -DskipTests -q

# ── Stage 2: Runtime ───────────────────────────────────────────────────────
# Use the official Apache Spark image that spark-operator expects.
# Pin to the exact Spark version to avoid surprise upgrades.
FROM apache/spark:3.5.1-scala2.12-java11-python3-ubuntu

USER root

# Application directory
RUN mkdir -p /app
WORKDIR /app

# Copy the uber-jar from the build stage
COPY --from=builder /build/target/spark-cdc-materializer-*-uber.jar \
     /app/spark-cdc-materializer-1.0.0-SNAPSHOT-uber.jar

# Default config file (overridden by ConfigMap mount at /app/config/application.yaml)
COPY src/main/resources/application.yaml /app/application.yaml

# Spark runs as user 185 (UID defined in the base image)
RUN chown -R 185:185 /app
USER 185

ENTRYPOINT ["/opt/entrypoint.sh"]
