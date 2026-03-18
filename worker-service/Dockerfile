# Build context must be the project root.
FROM maven:3.9-eclipse-temurin-17 AS builder

WORKDIR /build

COPY pom.xml .
COPY core/pom.xml core/pom.xml
COPY scheduler-service/pom.xml scheduler-service/pom.xml
COPY worker-service/pom.xml worker-service/pom.xml
RUN mvn dependency:go-offline -q

COPY core/src core/src
COPY worker-service/src worker-service/src
RUN mvn -pl core,worker-service -am package -DskipTests -q

# ── Runtime ───────────────────────────────────────────────────────────────────
FROM eclipse-temurin:17-jre

WORKDIR /app
COPY --from=builder /build/worker-service/target/worker-service-*.jar app.jar

EXPOSE 8081
ENTRYPOINT ["java", "-jar", "app.jar"]
