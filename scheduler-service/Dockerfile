# Build the fat JAR from the multi-module Maven project root.
# Context must be the project root (docker compose sets this).
FROM maven:3.9-eclipse-temurin-17 AS builder

WORKDIR /build

# Cache dependency layer — copy only POMs first
COPY pom.xml .
COPY core/pom.xml core/pom.xml
COPY scheduler-service/pom.xml scheduler-service/pom.xml
COPY worker-service/pom.xml worker-service/pom.xml
RUN mvn dependency:go-offline -q

# Copy source and build (skip tests — integration tests require running containers)
COPY core/src core/src
COPY scheduler-service/src scheduler-service/src
RUN mvn -pl core,scheduler-service -am package -DskipTests -q

# ── Runtime ───────────────────────────────────────────────────────────────────
FROM eclipse-temurin:17-jre

WORKDIR /app
COPY --from=builder /build/scheduler-service/target/scheduler-service-*.jar app.jar

EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
