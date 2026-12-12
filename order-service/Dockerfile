FROM maven:3.9.11-eclipse-temurin-21 AS deps
WORKDIR /src
COPY contracts/proto contracts/proto
COPY order-service/pom.xml order-service/pom.xml
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp -f order-service/pom.xml test-compile
FROM deps AS build
COPY order-service/src/main order-service/src/main
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp -f order-service/pom.xml package -DskipTests

FROM eclipse-temurin:21.0.9_10-jre-alpine
COPY --from=build /src/order-service/target/order-service-1.0.0.jar /app.jar
USER 10001:10001
ENTRYPOINT ["java","-XX:MaxRAMPercentage=60","-jar","/app.jar"]
