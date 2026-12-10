# Multi-stage build for Hooklane API Service (Java 21)
FROM eclipse-temurin:21-jdk-alpine AS build
WORKDIR /workspace
COPY .mvn .mvn
COPY mvnw pom.xml ./
COPY webhook-common/pom.xml webhook-common/pom.xml
COPY webhook-api/pom.xml webhook-api/pom.xml
COPY webhook-worker/pom.xml webhook-worker/pom.xml
COPY chaos-receiver/pom.xml chaos-receiver/pom.xml
RUN ./mvnw -q -B dependency:go-offline -pl webhook-common,webhook-api -am || true
COPY webhook-common/src webhook-common/src
COPY webhook-api/src webhook-api/src
RUN ./mvnw -q -B package -DskipTests -pl webhook-api -am

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S hooklane && adduser -S hooklane -G hooklane
WORKDIR /app
COPY --from=build /workspace/webhook-api/target/webhook-api-*.jar app.jar
USER hooklane
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]
