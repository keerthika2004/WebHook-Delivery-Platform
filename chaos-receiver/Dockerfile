# Multi-stage build for Hooklane Chaos Receiver (Java 21)
FROM eclipse-temurin:21-jdk-alpine AS build
WORKDIR /workspace
COPY .mvn .mvn
COPY mvnw pom.xml ./
COPY webhook-common/pom.xml webhook-common/pom.xml
COPY webhook-api/pom.xml webhook-api/pom.xml
COPY webhook-worker/pom.xml webhook-worker/pom.xml
COPY chaos-receiver/pom.xml chaos-receiver/pom.xml
RUN ./mvnw -q -B dependency:go-offline -pl webhook-common,chaos-receiver -am || true
COPY webhook-common/src webhook-common/src
COPY chaos-receiver/src chaos-receiver/src
RUN ./mvnw -q -B package -DskipTests -pl chaos-receiver -am

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S hooklane && adduser -S hooklane -G hooklane
WORKDIR /app
COPY --from=build /workspace/chaos-receiver/target/chaos-receiver-*.jar app.jar
USER hooklane
EXPOSE 8089
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]
