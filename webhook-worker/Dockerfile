# Multi-stage build for Hooklane Worker Service (Java 21, Spot-safe graceful shutdown)
FROM eclipse-temurin:21-jdk-alpine AS build
WORKDIR /workspace
COPY .mvn .mvn
COPY mvnw pom.xml ./
COPY webhook-common/pom.xml webhook-common/pom.xml
COPY webhook-api/pom.xml webhook-api/pom.xml
COPY webhook-worker/pom.xml webhook-worker/pom.xml
COPY chaos-receiver/pom.xml chaos-receiver/pom.xml
RUN ./mvnw -q -B dependency:go-offline -pl webhook-common,webhook-worker -am || true
COPY webhook-common/src webhook-common/src
COPY webhook-worker/src webhook-worker/src
RUN ./mvnw -q -B package -DskipTests -pl webhook-worker -am

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S hooklane && adduser -S hooklane -G hooklane
WORKDIR /app
COPY --from=build /workspace/webhook-worker/target/webhook-worker-*.jar app.jar
USER hooklane
EXPOSE 8081
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]
