# ---------- Build stage ----------
FROM maven:3.9.9-eclipse-temurin-21 AS build

WORKDIR /workspace

COPY pom.xml ./
COPY src/ src/

RUN mvn -B -Dmaven.test.skip=true package

# ---------- Runtime stage ----------
FROM eclipse-temurin:21-jre

WORKDIR /app

RUN groupadd --system spring \
    && useradd --system --gid spring spring

COPY --from=build \
    /workspace/target/account-balance-service-0.0.1-SNAPSHOT.jar \
    app.jar

RUN chown -R spring:spring /app

USER spring:spring

EXPOSE 8282

ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]
