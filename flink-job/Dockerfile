FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml .
COPY src src
RUN mvn -B -q package -DskipTests

FROM flink:2.3.1-java21
COPY --from=build /src/target/bikeshare-flink-job.jar /opt/flink/usrlib/bikeshare-flink-job.jar
