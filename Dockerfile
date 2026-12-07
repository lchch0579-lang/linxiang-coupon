FROM maven:3.9.9-eclipse-temurin-8 AS builder
WORKDIR /workspace
COPY pom.xml ./
RUN mvn -B -ntp dependency:go-offline
COPY src ./src
RUN mvn -B -ntp -DskipTests package

FROM eclipse-temurin:8-jre
WORKDIR /app
RUN addgroup --system app && adduser --system --ingroup app app
COPY --from=builder /workspace/target/linxiang-coupon-0.0.1-SNAPSHOT.jar app.jar
USER app
EXPOSE 8081
ENTRYPOINT ["java", "-XX:+ExitOnOutOfMemoryError", "-Drocketmq.client.logUseSlf4j=true", "-jar", "/app/app.jar"]
